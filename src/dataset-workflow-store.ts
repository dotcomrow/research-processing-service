import type { PoolClient } from "pg";
import { z } from "zod";
import { pool, withWorkspace } from "./db.js";
import { lockSignalWorkspaceAccess, WorkspaceUnavailable, type SignalReleaseChannel } from "./signal-answer.js";
import { datasetDefinition, loadProjectDataset, previewDatasetWorkflow } from "./dataset-workflow.js";

type Scope={workspaceId:string;projectId:string};
const schedule=z.enum(["manual","daily","weekly"]);
export const datasetSaveInput=z.object({name:z.string().trim().min(1).max(100),revision:z.number().int().min(0).max(2147483646),
  definition:datasetDefinition,schedule});
export const datasetPreviewInput=z.object({definition:datasetDefinition});
const columns="id,name,revision,definition,schedule,next_run_at,last_run_at,last_run,last_error";
type Workflow={id:string;name:string;revision:number;definition:unknown;schedule:z.infer<typeof schedule>;next_run_at:string|null;last_run_at:string|null;last_run:unknown;last_error:string|null};
export async function loadDatasetWorkflow(client:PoolClient,scope:Scope,principal:string,channel:SignalReleaseChannel){
  const {rows:[workflow]}=await client.query<Workflow>(
    `SELECT ${columns} FROM research.dataset_workflows WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4`,
    [scope.workspaceId,scope.projectId,principal,channel]);
  return {datasetWorkflow:workflow??null};
}
export async function saveDatasetWorkflow(client:PoolClient,scope:Scope,principal:string,channel:SignalReleaseChannel,input:z.infer<typeof datasetSaveInput>){
  const values=[scope.workspaceId,scope.projectId,principal,channel,input.name,JSON.stringify(input.definition),input.schedule];
  const {rows:[workflow]}=await client.query<Workflow>(input.revision===0
    ?`INSERT INTO research.dataset_workflows (workspace_id,project_id,principal_id,release_channel,name,definition,schedule,next_run_at)
      VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,CASE WHEN $7='manual' THEN NULL ELSE now() END)
      ON CONFLICT(workspace_id,project_id,principal_id,release_channel) DO NOTHING RETURNING ${columns}`
    :`UPDATE research.dataset_workflows SET name=$5,definition=$6::jsonb,schedule=$7,revision=revision+1,
      next_run_at=CASE WHEN $7='manual' THEN NULL ELSE now() END,last_run_at=NULL,last_run=NULL,last_error=NULL,updated_at=now()
      WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4 AND revision=$8 RETURNING ${columns}`,
    input.revision===0?values:[...values,input.revision]);
  return workflow;
}
export async function previewProjectDataset(client:PoolClient,scope:Scope,definition:unknown){
  // A preview never sends anything. Bound database work as well as returned rows.
  await client.query("SET LOCAL statement_timeout='20s'");
  const {dataset,truncated}=await loadProjectDataset(client,scope.workspaceId,scope.projectId);
  return previewDatasetWorkflow(client,definition,dataset,truncated);
}
export async function advanceDatasetWorkflows(channel:SignalReleaseChannel){
  const {rows}=await pool.query<{workflow_id:string;workspace_id:string}>("SELECT * FROM research.pending_dataset_workflows($1)",[channel]);
  for(const {workflow_id:id,workspace_id:workspaceId} of rows){
    try{
      await withWorkspace(workspaceId,async client=>{
        const {rows:[owner]}=await client.query<{principal_id:string}>(
          "SELECT principal_id FROM research.dataset_workflows WHERE id=$1 AND workspace_id=$2 AND release_channel=$3 AND next_run_at<=now()",
          [id,workspaceId,channel]);
        if(!owner)return;
        try {await lockSignalWorkspaceAccess(client,channel,workspaceId,owner.principal_id);}
        catch(error){
          if(!(error instanceof WorkspaceUnavailable))throw error;
          await client.query("UPDATE research.dataset_workflows SET schedule='manual',next_run_at=NULL,last_error='workspace_unavailable' WHERE id=$1 AND workspace_id=$2 AND release_channel=$3",[id,workspaceId,channel]);
          return;
        }
        const {rows:[run]}=await client.query<{project_id:string;definition:unknown;schedule:"daily"|"weekly"}>(
          `SELECT f.project_id,f.definition,f.schedule FROM research.dataset_workflows f
            JOIN research.projects p ON p.id=f.project_id AND p.workspace_id=f.workspace_id
            WHERE f.id=$1 AND f.workspace_id=$2 AND f.release_channel=$3 AND f.next_run_at<=now()
              AND f.schedule<>'manual' AND p.status='active' FOR UPDATE OF f SKIP LOCKED`,[id,workspaceId,channel]);
        if(!run)return;
        const result=await previewProjectDataset(client,{workspaceId,projectId:run.project_id},run.definition);
        // Save a bounded summary for the exact revision; no external actions run
        // on the scheduled evaluator until a delivery adapter is explicitly enabled.
        await client.query(`UPDATE research.dataset_workflows SET last_run=$2::jsonb,last_run_at=now(),last_error=NULL,
          next_run_at=now()+CASE WHEN schedule='daily' THEN interval '1 day' ELSE interval '7 days' END
          WHERE id=$1 AND workspace_id=$3 AND release_channel=$4`,[id,JSON.stringify(result),workspaceId,channel]);
      });
    }catch(error){
      console.warn("[signal-dataset-workflows] evaluation delayed",{workflowId:id});
      await withWorkspace(workspaceId,client=>client.query(
        `UPDATE research.dataset_workflows SET last_error='evaluation_failed',next_run_at=now()+interval '1 hour'
          WHERE id=$1 AND workspace_id=$2 AND release_channel=$3 AND next_run_at<=now() AND schedule<>'manual'`,[id,workspaceId,channel]));
    }
  }
}
