import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { PoolClient } from "pg";
import { datasetDefinition, filterDataset, finishDatasetStage, loadProjectDataset, selectDataset, type DatasetDefinition, type Row } from "./dataset-workflow.js";
import { failedDatasetBatch, inferDatasetBatchPartial, type Infer } from "./dataset-ai.js";
import { deliverDatasetBatch, loadDatasetIntegration, type DeliveryCheckpoint } from "./dataset-integrations.js";
import { inferDataset } from "./ollama.js";
import { pool, withWorkspace } from "./db.js";
import { lockSignalWorkspaceAccess, WorkspaceUnavailable, type SignalReleaseChannel } from "./signal-answer.js";

type AiMetrics={initialCalls:number;repairCalls:number;repairRows:number;modelElapsedMs:number};
type Summary=Awaited<ReturnType<typeof finishDatasetStage>>["summary"]&{aiMetrics?:AiMetrics};
type BatchError={stageId:string;code:string;offset:number;attempt:number;elapsedMs:number};
// Only allowlisted codes cross the progress/log boundary. Unexpected errors
// may contain provider bodies or source text; never expose their messages.
export function datasetFailureCode(error:unknown):string{
  if(error instanceof z.ZodError)return "dataset_ai_schema";
  if(error instanceof SyntaxError)return "dataset_ai_invalid_json";
  if(error instanceof Error){
    if(["dataset_ai_requires_internal_ollama","dataset_ai_timeout","dataset_ai_transport","dataset_ai_invalid_provider_json",
      "batch_limit","missing_input","incomplete_response","record_id_mismatch","missing_evidence","ungrounded_quote","invalid_span","inconsistent_labels","missing_classification","ai_call_budget_exhausted","dataset_run_deadline"].includes(error.message))return error.message;
    if(/^dataset_ai_http_[1-5][0-9]{2}$/.test(error.message))return error.message;
  }
  return "dataset_ai_unknown";
}
export type RunState={
  runId:string; startedAt:string; stageIndex:number; offset:number; attempt:number; calls:number;
  datasets:Record<string,Row[]>; working:Row[]|null; summaries:Summary[]; truncated:boolean;
  delivery?: DeliveryCheckpoint;
  deadlineStartedAt?: string;
  origin?: { lineage: string[]; loadTargetProject?: true };
  lastBatchError?:BatchError;lastBatchElapsedMs?:number;stageMetrics?:AiMetrics;
};
const maxBytes=30*1024*1024;
const maxCalls=600;
const callLimit=(d:DatasetDefinition)=>d.maxAiCalls??maxCalls;
function metrics(s:RunState):AiMetrics{return s.stageMetrics??=( {initialCalls:0,repairCalls:0,repairRows:0,modelElapsedMs:0} );}
export function initializeRun(dataset:Row[],truncated:boolean):RunState{
  return {runId:randomUUID(),startedAt:new Date().toISOString(),stageIndex:0,offset:0,attempt:0,calls:0,
    datasets:{project:dataset},working:null,summaries:[],truncated};
}
export function summarizeRun(s:RunState){
  const source=s.datasets.project!;
  return {inputCount:source.length,analyzedCount:source.filter(r=>r.analyzed===true).length,truncated:s.truncated,
    stages:s.summaries,calls:s.calls,runId:s.runId,startedAt:s.startedAt,
    completedAt:new Date().toISOString(),durationMs:Math.max(0,Date.now()-Date.parse(s.startedAt))};
}
function stageResult(row:Row,stageId:string){
  const ai=row.ai;
  if(!ai||typeof ai!=="object"||Array.isArray(ai))return;
  const result=ai[stageId];
  if(!result||typeof result!=="object"||Array.isArray(result))return;
  return result;
}
// Only semantic failures merit a one-row repair. Old checkpoints lack failureCode;
// allow those records one repair as well, but never retry a completed repair.
function repairable(row:Row,stageId:string){
  const r=stageResult(row,stageId);
  return r?.status==="failed"&&r.repairAttempted!==true&&
    (r.failureCode===undefined||["record_id_mismatch","dataset_ai_schema","dataset_ai_invalid_json","missing_evidence","ungrounded_quote","incomplete_response","invalid_span","inconsistent_labels","missing_classification"].includes(String(r.failureCode)));
}
function futureCallReserve(s:RunState,d:DatasetDefinition){
  // Every stage can only retain or group earlier rows, so project size is an
  // upper bound. Reserve both initial attempts and their single batch retry.
  return d.stages.slice(s.stageIndex+1).reduce((n,stage)=>n+(stage.ai?2*Math.ceil(s.datasets.project!.length/stage.ai.batchSize):0),0);
}
export function progress(s:RunState,d:DatasetDefinition){
  const stage=d.stages[s.stageIndex];
  const delivery = s.delivery && stage ? {
    delivering: true,
    deliveryError: s.delivery.error,
    processed: s.delivery.offset,
    total: s.datasets[stage.id]!.length,
  } : undefined;
  const total=stage?(s.working?.length??filterDataset(stage,selectDataset(d,s.datasets,stage.input,stage.inputList)).length):0;
  const counts={aiSucceeded:0,aiFailed:0,aiUnlabeled:0};
  if(stage?.ai){
    for(const row of (s.working??[]).slice(0,s.offset)){
      const result=stageResult(row,stage.id);
      if(!result)continue;
      if(result.status==="failed")counts.aiFailed++;
      else if(result.status==="succeeded"){
        counts.aiSucceeded++;
        const values=result.values;
        if(values&&typeof values==="object"&&!Array.isArray(values)&&Object.values(values).every(v=>v===null))counts.aiUnlabeled++;
      }
    }
  }
  return {runId:s.runId,stageIndex:s.stageIndex,stageCount:d.stages.length,stageName:stage?.name??null,
    processed:s.offset,total,...delivery,calls:s.calls,inputCount:s.datasets.project!.length,
    ...(stage?.ai&&!delivery?{...counts,attempt:s.attempt,repairPending:s.calls<callLimit(d)-futureCallReserve(s,d)?Math.min(
      (s.working??[]).slice(0,s.offset).filter(r=>repairable(r,stage.id)).length,
      Math.max(0,(stage.ai.repairLimit??2000)-(s.working??[]).filter(r=>stageResult(r,stage.id)?.repairAttempted===true).length)):0,
      lastBatchElapsedMs:s.lastBatchElapsedMs,lastBatchError:s.lastBatchError,aiMetrics:s.stageMetrics}:{} )};
}
/** Advance at most one bounded remote request, or one SQL stage. Retry a bad batch once;
 * retain failed rows explicitly instead of inventing or silently dropping results. */
export async function stepDatasetRun(client:Pick<PoolClient,"query">,d:DatasetDefinition,s:RunState,infer:Infer):Promise<RunState>{
  const stage=d.stages[s.stageIndex];
  if(!stage || s.delivery)return s;
  const input=selectDataset(d,s.datasets,stage.input,stage.inputList);
  if(!s.working)s.working=filterDataset(stage,input);
  if(stage.ai&&s.offset<s.working.length){
    if(s.calls>=callLimit(d))throw new Error("ai_call_budget_exhausted");
    const batch=s.working.slice(s.offset,s.offset+stage.ai.batchSize);
    s.calls++;metrics(s).initialCalls++; // bounded including retry attempts
    const started=Date.now();
    try{
      const results=await inferDatasetBatchPartial(batch,stage.id,stage.ai,infer);
      const failed=results.find(r=>r.failure);
      if(failed){
        s.lastBatchError={stageId:stage.id,code:failed.failure!,offset:s.offset,attempt:s.attempt+1,elapsedMs:Date.now()-started};
        console.warn("[signal-dataset-runs] local AI batch had invalid rows",{runId:s.runId,model:stage.ai.model,...s.lastBatchError,
          failedRows:results.filter(r=>r.failure).length});
      }
      s.working.splice(s.offset,batch.length,...results.map(r=>r.row));
      s.offset+=batch.length;s.attempt=0;
    }catch(error){
      const code=datasetFailureCode(error);
      s.lastBatchError={stageId:stage.id,code,offset:s.offset,attempt:s.attempt+1,elapsedMs:Date.now()-started};
      console.warn("[signal-dataset-runs] local AI batch failed",{runId:s.runId,model:stage.ai.model,...s.lastBatchError});
      if(s.attempt===0)s.attempt=1;
      else {
        s.working.splice(s.offset,batch.length,...failedDatasetBatch(batch,stage.id,stage.ai,code));
        s.offset+=batch.length;s.attempt=0;
      }
    }
    s.lastBatchElapsedMs=Date.now()-started;metrics(s).modelElapsedMs+=s.lastBatchElapsedMs;
    return s;
  }
  // Repair only invalid rows once before downstream stages consume the output.
  // Span profiles use a smaller configurable batch and failure-specific instructions.
  // The state, attempted row markers and counters are committed together.
  if(stage.ai&&s.calls<callLimit(d)-futureCallReserve(s,d)){
    const ai=stage.ai;
    const alreadyRepaired=s.working.filter(r=>stageResult(r,stage.id)?.repairAttempted===true).length;
    const repairRemaining=Math.max(0,(ai.repairLimit??2000)-alreadyRepaired);
    const indices=s.working.flatMap((r,i)=>repairable(r,stage.id)?[i]:[])
      .slice(0,Math.min(repairRemaining,ai.repairBatchSize??1));
    if(indices.length){
      const started=Date.now();s.calls++;metrics(s).repairCalls++;metrics(s).repairRows+=indices.length;
      const rows=indices.map(i=>s.working![i]!);
      let results:Awaited<ReturnType<typeof inferDatasetBatchPartial>>|undefined;
      let batchFailure:string|undefined;
      try{
        const reasons=rows.map(r=>String(stageResult(r,stage.id)?.failureCode??"record_id_mismatch"));
        results=await inferDatasetBatchPartial(rows,stage.id,ai,infer,ai.evidenceMode==="span"?reasons:undefined);
      }catch(error){batchFailure=datasetFailureCode(error);}
      for(const [j,i] of indices.entries()){
        const result=results?.[j];
        const failure=batchFailure??result?.failure??(!result?"record_id_mismatch":undefined);
        if(failure){
          s.working[i]=failedDatasetBatch([rows[j]!],stage.id,ai,failure,true)[0]!;
          s.lastBatchError={stageId:stage.id,code:failure,offset:i,attempt:1,elapsedMs:Date.now()-started};
        }else{
          const repaired=result!.row;
          const a=repaired.ai as Record<string,Row>;
          s.working[i]={...repaired,ai:{...a,[stage.id]:{...a[stage.id],repairAttempted:true}}};
        }
      }
      s.lastBatchElapsedMs=Date.now()-started;metrics(s).modelElapsedMs+=s.lastBatchElapsedMs;
      return s;
    }
  }
  const {output,summary}=await finishDatasetStage(client,stage,input.length,s.working);
  s.datasets[stage.id]=output;s.summaries.push({...summary,...(stage.ai?{aiMetrics:metrics(s)}:{})});
  s.offset=0;s.attempt=0;s.working=null;s.lastBatchError=undefined;s.lastBatchElapsedMs=undefined;s.stageMetrics=undefined;
  if (stage.integration && output.length) s.delivery = { offset: 0 };
  else s.stageIndex++;
  return s;
}
type DatasetRunKey={id:string;workspaceId:string;channel:SignalReleaseChannel};
type Claim={definition:unknown;state:RunState;lease:string;principal:string;revision:number};
async function claim(k:DatasetRunKey):Promise<Claim|undefined>{
  return withWorkspace(k.workspaceId,async client=>{
    const {rows:[owner]}=await client.query<{principal_id:string}>(
      "SELECT principal_id FROM research.dataset_workflows WHERE id=$1 AND workspace_id=$2 AND release_channel=$3",[k.id,k.workspaceId,k.channel]);
    if(!owner)return;
    try{await lockSignalWorkspaceAccess(client,k.channel,k.workspaceId,owner.principal_id);}
    catch(e){
      if(!(e instanceof WorkspaceUnavailable))throw e;
      await client.query("UPDATE research.dataset_workflows SET run_status='failed',run_state=NULL,run_progress=NULL,run_requested=false,run_lease=NULL,run_lease_until=NULL,schedule='manual',next_run_at=NULL,last_error='workspace_unavailable' WHERE id=$1 AND workspace_id=$2 AND release_channel=$3",[k.id,k.workspaceId,k.channel]);
      return;
    }
    const {rows:[f]}=await client.query<{project_id:string;definition:unknown;run_state:RunState|null;run_status:string;revision:number}>(
      `SELECT f.project_id,f.definition,f.run_state,f.run_status,f.revision FROM research.dataset_workflows f
        JOIN research.projects p ON p.id=f.project_id AND p.workspace_id=f.workspace_id
       WHERE f.id=$1 AND f.workspace_id=$2 AND f.release_channel=$3 AND p.status='active'
        AND (f.run_status='running' OR f.run_requested OR (f.schedule<>'manual' AND f.next_run_at<=now()))
        AND (f.run_lease_until IS NULL OR f.run_lease_until<=now()) FOR UPDATE OF f SKIP LOCKED`,
      [k.id,k.workspaceId,k.channel]);
    if(!f)return;
    const definition=datasetDefinition.parse(f.definition);
    await client.query("SET LOCAL statement_timeout='20s'");
    const previous = f.run_state;
    const checkpoint = previous && (f.run_status === "running" || previous.delivery?.error ||
      (f.run_status === "queued" && previous.origin)) ? previous : null;
    const state: RunState = checkpoint ?? await loadProjectDataset(client, k.workspaceId, f.project_id, definition.sourceFields)
      .then(r => initializeRun(r.dataset, r.truncated));
    if (state.origin?.loadTargetProject) {
      const { dataset, truncated } = await loadProjectDataset(client, k.workspaceId, f.project_id, definition.sourceFields);
      state.datasets.project = dataset;
      state.truncated = truncated;
      delete state.origin.loadTargetProject;
    }
    if (checkpoint && f.run_status !== "running") state.deadlineStartedAt = new Date().toISOString();
    const serialized=JSON.stringify(state);
    if(Buffer.byteLength(serialized)>maxBytes)throw new Error("dataset_storage_budget");
    const lease=randomUUID();
    // Lease is longer than the capped local inference request; state is durable before it begins.
    await client.query(`UPDATE research.dataset_workflows SET run_status='running',run_requested=false,run_state=$2::jsonb,
       run_progress=$3::jsonb,run_lease=$4,run_lease_until=now()+interval '5 minutes',updated_at=now(),last_error=NULL
       WHERE id=$1`,[k.id,serialized,JSON.stringify(progress(state,definition)),lease]);
    return {definition,state,lease,principal:owner.principal_id,revision:f.revision};
  });
}
async function complete(k:DatasetRunKey,c:Claim,state:RunState,error:string|null){
  const def=datasetDefinition.parse(c.definition);
  const done=state.stageIndex>=def.stages.length;
  const serialized=JSON.stringify(state);
  if(Buffer.byteLength(serialized)>maxBytes)error="dataset_storage_budget";
  const baseSummary = summarizeRun(state);
  if(Buffer.byteLength(JSON.stringify(baseSummary))>249000)error="dataset_summary_budget";
  const keepDeliveryCheckpoint = error === "dataset_integration_delivery";
  await withWorkspace(k.workspaceId,async client=>{
    try{await lockSignalWorkspaceAccess(client,k.channel,k.workspaceId,c.principal);}
    catch(e){if(!(e instanceof WorkspaceUnavailable))throw e;
      await client.query("UPDATE research.dataset_workflows SET run_status='failed',run_state=NULL,run_progress=NULL,run_lease=NULL,run_lease_until=NULL,run_requested=false,schedule='manual',next_run_at=NULL,last_error='workspace_unavailable' WHERE id=$1 AND workspace_id=$2 AND run_lease=$3",[k.id,k.workspaceId,c.lease]);return;}
    let handoff;
    if (done && !error && def.then) {
      const parent = await client.query(
        `SELECT 1 FROM research.dataset_workflows WHERE id=$1 AND workspace_id=$2 AND
         release_channel=$3 AND run_lease=$4 AND revision=$5 FOR UPDATE`,
        [k.id, k.workspaceId, k.channel, c.lease, c.revision],
      );
      if (!parent.rowCount) return;
      handoff = await queueDatasetHandoff(client, k, c.principal, def, state);
      if (handoff.status === "waiting") {
        await client.query(
          `UPDATE research.dataset_workflows SET run_lease=NULL,run_lease_until=now()+interval '10 seconds',
           run_progress=$2::jsonb,updated_at=now() WHERE id=$1`,
          [k.id, JSON.stringify({ ...progress(state, def), handoff: handoff.status })],
        );
        return;
      }
    }
    const summary = JSON.stringify({ ...baseSummary, handoff });
    await client.query(`UPDATE research.dataset_workflows SET run_state=CASE WHEN $6 THEN run_state ELSE $2::jsonb END,
      run_status=$3,run_progress=$4::jsonb,run_lease=NULL,run_lease_until=NULL,updated_at=now(),last_error=$5,
      last_run=CASE WHEN $3='succeeded' THEN $7::jsonb ELSE last_run END,
      last_run_at=CASE WHEN $3='succeeded' THEN now() ELSE last_run_at END,
      next_run_at=CASE WHEN $3 IN ('succeeded','failed') AND schedule<>'manual'
        THEN now()+CASE WHEN schedule='daily' THEN interval '1 day' ELSE interval '7 days' END ELSE next_run_at END
      WHERE id=$1 AND workspace_id=$8 AND release_channel=$9 AND run_lease=$10 AND revision=$11`,
    [k.id,error&&!keepDeliveryCheckpoint?null:serialized,error?"failed":done?"succeeded":"running",JSON.stringify(progress(state,def)),error,!!error&&!keepDeliveryCheckpoint,error?null:summary,k.workspaceId,k.channel,c.lease,c.revision]);
  });
}
export async function queueDatasetHandoff(
  client: PoolClient, key: DatasetRunKey, principal: string, definition: DatasetDefinition, state: RunState,
) {
  const action = definition.then!;
  const lineage = [...(state.origin?.lineage ?? []), key.id];
  if (lineage.includes(action.workflowId) || lineage.length >= 8) return { status: "loop" as const };
  const { rows: [target] } = await client.query<{ busy: boolean }>(
    `SELECT (f.run_status IN ('running','queued') OR f.run_requested
         OR coalesce(f.run_lease_until > now(),false) OR coalesce(f.last_error='dataset_integration_delivery',false)) AS busy
       FROM research.dataset_workflows f JOIN research.projects p
         ON p.id=f.project_id AND p.workspace_id=f.workspace_id AND p.status='active'
       WHERE f.id=$1 AND f.workspace_id=$2 AND f.release_channel=$3 AND f.principal_id=$4 AND f.revision=$5
         AND f.definition->>'trigger'='workflow'`,
    [action.workflowId, key.workspaceId, key.channel, principal, action.revision],
  );
  if (!target) return { status: "unavailable" as const };
  if (target.busy) return { status: "waiting" as const };
  const { input } = action;
  const rows = input.source === "stage" ? selectDataset(definition, state.datasets, input.stageId, input.list)
    : input.source === "project" ? state.datasets.project! : [];
  const next = initializeRun(rows, input.source !== "target-project" && state.truncated);
  next.origin = input.source === "target-project" ? { lineage, loadTargetProject: true } : { lineage };
  const { rowCount } = await client.query(
    `WITH available AS (
       SELECT id FROM research.dataset_workflows WHERE id=$1 AND workspace_id=$2 AND release_channel=$3 AND principal_id=$4
         AND revision=$5 AND run_status NOT IN ('running','queued') AND NOT run_requested
         AND (run_lease_until IS NULL OR run_lease_until<=now()) AND last_error IS DISTINCT FROM 'dataset_integration_delivery'
         FOR UPDATE SKIP LOCKED
     ) UPDATE research.dataset_workflows SET run_state=$6::jsonb,run_status='queued',run_requested=true,
       run_progress=NULL,updated_at=now(),last_error=NULL,run_lease=NULL,run_lease_until=NULL
       WHERE id IN (SELECT id FROM available)`,
    [action.workflowId, key.workspaceId, key.channel, principal, action.revision, JSON.stringify(next)],
  );
  if (!rowCount) return { status: "waiting" as const };
  return { status: "queued" as const, recordCount: input.source === "target-project" ? null : rows.length, workflowId: action.workflowId };
}

async function advanceDelivery(k: DatasetRunKey, c: Claim, definition: DatasetDefinition) {
  const { state } = c;
  const delivery = state.delivery!;
  const stage = definition.stages[state.stageIndex]!;
  const ref = stage.integration!;
  const rows = state.datasets[stage.id]!;
  const integration = await withWorkspace(k.workspaceId, async client => {
    await lockSignalWorkspaceAccess(client, k.channel, k.workspaceId, c.principal);
    const lease = await client.query(
      `SELECT 1 FROM research.dataset_workflows f JOIN research.projects p
         ON p.id=f.project_id AND p.workspace_id=f.workspace_id AND p.status='active'
       WHERE f.id=$1 AND f.workspace_id=$2 AND f.release_channel=$3 AND f.revision=$4
         AND f.run_lease=$5 AND f.run_lease_until > now()`,
      [k.id, k.workspaceId, k.channel, c.revision, c.lease],
    );
    if (lease.rowCount) return loadDatasetIntegration(client, k.workspaceId, c.principal, k.channel, ref);
  });
  if (!integration) {
    delivery.error = "integration_unavailable";
    return "dataset_integration_delivery";
  }
  state.delivery = await deliverDatasetBatch(integration.endpoint, ref, rows, delivery.offset,
    { runId: state.runId, stageId: stage.id });
  if (state.delivery.error) return "dataset_integration_delivery";
  if (state.delivery.offset === rows.length) {
    state.summaries[state.stageIndex]!.integration!.delivered = rows.length;
    delete state.delivery;
    state.stageIndex++;
  }
  return null;
}

export async function advanceDatasetRuns(channel:SignalReleaseChannel){
  const {rows}=await pool.query<{workflow_id:string;workspace_id:string}>("SELECT * FROM research.pending_dataset_workflows($1)",[channel]);
  // A single in-flight inference per channel; no parallel GPU fan-out.
  for(const {workflow_id:id,workspace_id:workspaceId} of rows){
    const k={id,workspaceId,channel};
    let c:Claim|undefined;
    let delivering = false;
    try{
      c=await claim(k);if(!c)continue;
      const definition = datasetDefinition.parse(c.definition);
      delivering = Boolean(c.state.delivery) || Boolean(definition.then && c.state.stageIndex >= definition.stages.length);
      if(Date.now()-Date.parse(c.state.deadlineStartedAt ?? c.state.startedAt)>(definition.maxRunMinutes??1440)*60*1000) {
        if (c.state.delivery) {
          c.state.delivery.error = "dataset_run_deadline";
          await complete(k, c, c.state, "dataset_integration_delivery");
        } else {
          await complete(k, c, c.state, "dataset_run_deadline");
        }
        continue;
      }
      if (c.state.delivery) {
        const error = await advanceDelivery(k, c, definition);
        await complete(k, c, c.state, error);
      } else {
        const state = await stepDatasetRun(pool, definition, c.state, inferDataset);
        await complete(k, c, state, null);
      }
    }catch(error){
      console.warn("[signal-dataset-runs] run failed",{workflowId:id});
      // A database interruption after a receiver write can leave an ambiguous
      // commit. Keep the durable lease and replay from its checkpoint on expiry.
      if (delivering) continue;
      if(c){const code=datasetFailureCode(error);await complete(k,c,c.state,["ai_call_budget_exhausted","dataset_run_deadline"].includes(code)?code:"dataset_run_failed");}
      else await withWorkspace(workspaceId,client=>client.query(
        `UPDATE research.dataset_workflows SET run_status='failed',run_requested=false,last_error=$4,
        next_run_at=CASE WHEN schedule='manual' THEN NULL ELSE now()+interval '1 hour' END
        WHERE id=$1 AND workspace_id=$2 AND release_channel=$3 AND (run_lease_until IS NULL OR run_lease_until<=now())`,[id,workspaceId,channel,error instanceof Error && error.message === "dataset_source_fields_too_large"
          ? error.message : "dataset_initialization_failed"]));
    }
  }
}
