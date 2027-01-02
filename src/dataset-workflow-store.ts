import type { PoolClient } from "pg";
import { z } from "zod";

import { type SignalReleaseChannel } from "./signal-answer.js";
import { datasetDefinition, loadProjectDataset, previewDatasetWorkflow, type DatasetDefinition } from "./dataset-workflow.js";

type Scope={workspaceId:string;projectId:string};
const schedule=z.enum(["manual","daily","weekly"]);
export const datasetSaveInput=z.object({name:z.string().trim().min(1).max(100),revision:z.number().int().min(0).max(2147483646),
  definition:datasetDefinition,schedule}).refine(
    input => input.definition.trigger !== "workflow" || input.schedule === "manual",
    { message: "A workflow-triggered workflow cannot have a schedule." },
  );
export const datasetPreviewInput=z.object({definition:datasetDefinition});
const columns="id,name,revision,definition,schedule,next_run_at,last_run_at,last_run,last_error,run_status,run_progress";
type Workflow={id:string;name:string;revision:number;definition:unknown;schedule:z.infer<typeof schedule>;next_run_at:string|null;last_run_at:string|null;last_run:unknown;last_error:string|null;run_status:string};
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
      next_run_at=CASE WHEN $7='manual' THEN NULL ELSE now() END,last_run_at=NULL,last_run=NULL,last_error=NULL,run_status='idle',run_requested=false,run_state=NULL,run_progress=NULL,updated_at=now()
      WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4 AND revision=$8 AND run_status<>'running' AND NOT run_requested RETURNING ${columns}`,
    input.revision===0?values:[...values,input.revision]);
  return workflow;
}
export async function previewProjectDataset(client:PoolClient,scope:Scope,definition:DatasetDefinition){
  // A preview never sends anything. Bound database work as well as returned rows.
  await client.query("SET LOCAL statement_timeout='20s'");
  const {dataset,truncated}=await loadProjectDataset(client,scope.workspaceId,scope.projectId,definition.sourceFields);
  return previewDatasetWorkflow(client,definition,dataset,truncated);
}
export async function queueDatasetRun(client:PoolClient,scope:Scope,principal:string,channel:SignalReleaseChannel,revision:number){
  const {rows:[workflow]}=await client.query<Workflow>(
    `UPDATE research.dataset_workflows SET run_requested=true,run_status='queued',run_progress=NULL,run_state=CASE WHEN last_error='dataset_integration_delivery' THEN run_state ELSE NULL END,last_error=NULL,updated_at=now()
      WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4
        AND revision=$5 AND run_status NOT IN ('running','queued')
        AND ((definition->>'trigger') IS DISTINCT FROM 'workflow' OR last_error='dataset_integration_delivery') RETURNING ${columns}`,
    [scope.workspaceId,scope.projectId,principal,channel,revision]);
  if(!workflow){const current=await loadDatasetWorkflow(client,scope,principal,channel);if(current.datasetWorkflow?.revision!==revision)throw new Error("Reload the current saved workflow before running.");return current;}
  return {datasetWorkflow:workflow};
}
export const datasetResultsInput=z.object({stageId:z.string().regex(/^[a-z][a-z0-9_-]{0,39}$/),offset:z.number().int().min(0).max(2000)});
export async function readDatasetResults(client:PoolClient,scope:Scope,principal:string,channel:SignalReleaseChannel,input:z.infer<typeof datasetResultsInput>){
  // Stage results are workspace/owner/channel scoped. Return only the bounded owner-visible evidence text and classification fields.
  const {rows:[result]}=await client.query<{total:number;records:unknown}>(
    `SELECT jsonb_array_length(run_state->'datasets'->($5::text)) AS total,
       (SELECT coalesce(jsonb_agg(jsonb_build_object('id',r->'id','title',r->'title','app',r->'app',
          'source',r->'source','record',r->'record','text',left(r->>'text',2400),'evidenceIds',r->'evidenceIds','ai',r->'ai','group',r->'group','count',r->'count')),'[]'::jsonb)
        FROM (SELECT value AS r FROM jsonb_array_elements(run_state->'datasets'->($5::text)) OFFSET $6 LIMIT 10) page) AS records
      FROM research.dataset_workflows WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4
        AND run_status='succeeded' AND jsonb_typeof(run_state->'datasets'->($5::text))='array' AND $5::text<>'project'`,
    [scope.workspaceId,scope.projectId,principal,channel,input.stageId,input.offset]);
  return result??{total:0,records:[]};
}

export async function listDatasetHandoffTargets(client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel) {
  const { rows } = await client.query(
    `SELECT f.id,f.name,f.revision,p.name AS "projectName" FROM research.dataset_workflows f
      JOIN research.projects p ON p.id=f.project_id AND p.workspace_id=f.workspace_id AND p.status='active'
      WHERE f.workspace_id=$1 AND f.principal_id=$2 AND f.release_channel=$3 AND f.project_id<>$4
        AND f.definition->>'trigger'='workflow'
      ORDER BY p.name,f.name,f.id LIMIT 100`,
    [scope.workspaceId, principal, channel, scope.projectId],
  );
  return rows;
}

export async function validDatasetHandoff(
  client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel,
  next: NonNullable<z.infer<typeof datasetDefinition>["then"]>,
) {
  const { rowCount } = await client.query(
    `SELECT 1 FROM research.dataset_workflows f
      JOIN research.projects p ON p.id=f.project_id AND p.workspace_id=f.workspace_id AND p.status='active'
      WHERE f.workspace_id=$1 AND f.principal_id=$2 AND f.release_channel=$3 AND f.project_id<>$4
        AND f.id=$5 AND f.revision=$6 AND f.definition->>'trigger'='workflow'`,
    [scope.workspaceId, principal, channel, scope.projectId, next.workflowId, next.revision],
  );
  return rowCount === 1;
}
