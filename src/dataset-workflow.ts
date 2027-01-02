import { z } from "zod";
import type { PoolClient } from "pg";
import { readReviewEvidence } from "./review-evidence.js";
import { aiDefinition, type DatasetRow } from "./dataset-ai.js";
import { readPath } from "./result-pipeline.js";

type Json = z.infer<ReturnType<typeof z.json>>;
export type Row = DatasetRow;
type QueryClient = Pick<PoolClient,"query">;
const id = z.string().regex(/^[a-z][a-z0-9_-]{0,39}$/);
const path = z.string().max(160).regex(/^[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+){0,7}$/)
  .refine(s=>s.split(".").every(p=>!["__proto__","prototype","constructor"].includes(p)));
const scalar = z.union([z.string().max(500),z.number(),z.boolean(),z.null()]);
const rule = z.discriminatedUnion("operator",[
  z.strictObject({field:path,operator:z.literal("exists")}),
  z.strictObject({field:path,operator:z.literal("equals"),value:scalar}),
  z.strictObject({field:path,operator:z.literal("contains"),value:z.string().min(1).max(500)}),
  z.strictObject({field:path,operator:z.enum(["atLeast","atMost","greaterThan","lessThan"]),value:z.number()}),
]);
const integrationFields = z.array(path).min(1).max(16).refine(fields => new Set(fields).size === fields.length);
export const stage = z.strictObject({
  id, name:z.string().trim().min(1).max(100), input:id, inputList:z.enum(["passed","failed"]).optional(),
  rules:z.strictObject({match:z.enum(["all","any"]),conditions:z.array(rule).max(20)}),
  groupBy:z.array(z.strictObject({field:path,as:id})).max(5),
  ai:aiDefinition.optional(),
  outputs:z.array(z.enum(["notification","email","api"])).max(3),
  integration: z.strictObject({
    id: z.uuid(),
    revision: z.number().int().positive(),
    fields: integrationFields,
  }).optional(),
});
export const datasetList = z.discriminatedUnion("source", [
  z.strictObject({ source: z.literal("project") }),
  z.strictObject({ source: z.literal("target-project") }),
  z.strictObject({ source: z.literal("stage"), stageId: id, list: z.enum(["passed", "failed"]) }),
]);
const handoff = z.strictObject({
  workflowId: z.uuid(),
  revision: z.number().int().positive(),
  input: datasetList,
});
const sourceFields = z.array(z.strictObject({ path, as: id.refine(name => !["constructor", "prototype"].includes(name)) })).min(1).max(16)
  .refine(fields => new Set(fields.map(field => field.as)).size === fields.length, "Source field names must be unique.");
type SourceFields = z.infer<typeof sourceFields>;
export const datasetDefinition = z.strictObject({
  version:z.literal(1), maxAiCalls:z.number().int().min(1).max(600).optional(), maxRunMinutes:z.number().int().min(1).max(1440).optional(), stages:z.array(stage).min(1).max(12),
  trigger: z.literal("workflow").optional(),
  sourceFields: sourceFields.optional(),
  then: handoff.optional(),
}).superRefine(({stages, then},ctx)=>{
  const seen=new Set(["project"]);
  for(const [i,s] of stages.entries()) {
    if(seen.has(s.id)||!seen.has(s.input)) ctx.addIssue({code:"custom",path:["stages",i],message:"Stage IDs must be unique and inputs must be the project or an earlier stage."});
    if(s.input==="project" && s.inputList==="failed") ctx.addIssue({code:"custom",path:["stages",i,"inputList"],message:"Choose a stage to use its failed list."});
    if(s.ai&&s.groupBy.length)ctx.addIssue({code:"custom",path:["stages",i,"groupBy"],message:"Group AI output in a downstream stage."});
    if(new Set(s.groupBy.map(x=>x.as)).size!==s.groupBy.length) ctx.addIssue({code:"custom",path:["stages",i,"groupBy"],message:"Group aliases must be unique."});
    if(new Set(s.outputs).size!==s.outputs.length) ctx.addIssue({code:"custom",path:["stages",i,"outputs"],message:"Each output action may only appear once per stage."});
    seen.add(s.id);
  }
  if (then?.input.source === "stage" && (then.input.stageId === "project" || !seen.has(then.input.stageId))) {
    ctx.addIssue({code:"custom",path:["then","input"],message:"Choose the output of a configured step."});
  }
});
export type DatasetDefinition=z.infer<typeof datasetDefinition>;
export const datasetConfiguration = z.strictObject({
  kind: z.literal("signal.dataset-workflow"),
  version: z.literal(1),
  name: z.string().trim().min(1).max(100),
  schedule: z.enum(["manual","daily","weekly"]),
  definition: datasetDefinition,
  integrationBindings: z.array(z.strictObject({
    stageId: id,
    name: z.string().trim().min(1).max(100),
    fields: integrationFields,
  })).max(12).optional(),
}).superRefine((config, ctx) => {
  const stages = new Map(config.definition.stages.map(stage => [stage.id, stage]));
  const seen = new Set<string>();
  for (const binding of config.integrationBindings ?? []) {
    const stage = stages.get(binding.stageId);
    if (!stage || stage.integration || seen.has(binding.stageId)) {
      ctx.addIssue({code:"custom",path:["integrationBindings"],message:"Each binding must identify a unique, unbound workflow stage."});
    }
    seen.add(binding.stageId);
  }
  if (config.schedule !== "manual" && config.definition.trigger === "workflow") {
    ctx.addIssue({code:"custom",path:["schedule"],message:"A workflow-triggered workflow cannot have a schedule."});
  }
});
type Rule=z.infer<typeof rule>;
const get=(row:Row,field:string)=>readPath(row,field.split("."));
function matches(row:Row,rule:Rule):boolean {
  const actual=get(row,rule.field);
  if(rule.operator==="exists") return actual!==null && actual!==undefined && actual!=="";
  if(rule.operator==="equals") return actual!==undefined && actual===rule.value;
  if(rule.operator==="contains") return typeof actual==="string" ? actual.toLowerCase().includes(rule.value.toLowerCase())
    : Array.isArray(actual) && actual.some(x=>typeof x==="string"&&x.toLowerCase()===rule.value.toLowerCase());
  if (typeof actual !== "number") return false;
  switch (rule.operator) {
    case "atLeast": return actual >= rule.value;
    case "atMost": return actual <= rule.value;
    case "greaterThan": return actual > rule.value;
    case "lessThan": return actual < rule.value;
  }
}

const maximum=2000;
export async function loadProjectDataset(
  client: QueryClient, workspaceId: string, projectId: string, sourceFields?: SourceFields,
) {
  const fields = sourceFields ?? [];
  const projected = fields.length > 0;
  // Choose the latest revision of the source record, then collapse identical
  // copies in the same product/source. Never treat repeated snapshots as new reports.
  const {rows}=await client.query<{
    id:string; title:string|null; url:string|null; source:string; metadata:Row; market:Row|null;
    summary:string|null; extraction:unknown; analyzed:boolean; text:string|null;
    record: Row | null; record_oversize: boolean;
  }>(`WITH scoped AS (
    SELECT a.id,a.title,left(a.body_text,8000) AS text,a.canonical_url AS url,a.source_metadata AS metadata,a.content_sha256,a.captured_at,a.published_at,
      sc.source_type_key AS source,a.source_connection_id,
      CASE WHEN $4::boolean THEN coalesce(nullif(regexp_replace(a.source_external_id, '#sha256=[0-9a-f]{64}$', ''),''),a.id::text)
        ELSE NULL END AS external_identity,
      CASE WHEN sc.source_type_key='google-play' THEN nullif(a.source_metadata->>'package_id','')
           WHEN sc.source_type_key='apple-app-store' THEN nullif(a.source_metadata->>'track_id','') END AS product,
      aa.id IS NOT NULL AS analyzed,aa.summary_text AS summary,aa.result->'custom_extraction' AS extraction
    FROM research.artifacts a JOIN research.source_connections sc ON sc.id=a.source_connection_id AND sc.workspace_id=a.workspace_id
    LEFT JOIN LATERAL (SELECT id,summary_text,result FROM research.artifact_analyses
      WHERE artifact_id=a.id AND workspace_id=a.workspace_id AND project_id=a.project_id AND analysis_type='research-analysis'
      ORDER BY created_at DESC,id LIMIT 1) aa ON true
    WHERE a.workspace_id=$1 AND a.project_id=$2 AND a.deleted_at IS NULL
  ), listing AS (
    SELECT DISTINCT ON (source,product,metadata->>'country') source,product,metadata->>'country' AS country,metadata
    FROM scoped WHERE product IS NOT NULL AND metadata->>'record_kind'='listing'
    ORDER BY source,product,metadata->>'country',captured_at DESC,id
  ), revisions AS (
    SELECT DISTINCT ON (source,record_scope,record_identity) *
    FROM (
      SELECT *,
        CASE WHEN $4::boolean THEN source_connection_id::text ELSE coalesce(product,source_connection_id::text) END AS record_scope,
        CASE WHEN $4::boolean THEN external_identity
          WHEN product IS NOT NULL AND metadata->>'record_kind'='listing' THEN 'listing:'||coalesce(metadata->>'country','')
          ELSE coalesce(nullif(metadata->>'review_id',''),id::text) END AS record_identity
      FROM scoped
    ) keyed
    ORDER BY source,record_scope,record_identity,
      CASE WHEN NOT $4::boolean THEN published_at END DESC NULLS LAST,captured_at DESC,id
  ), unique_records AS (
    SELECT DISTINCT ON (source,record_scope,CASE WHEN $4::boolean THEN id::text ELSE content_sha256 END) *
    FROM revisions ORDER BY source,record_scope,CASE WHEN $4::boolean THEN id::text ELSE content_sha256 END,
      analyzed DESC,captured_at DESC,id
  ), selected AS (
    SELECT * FROM unique_records ORDER BY captured_at DESC,id LIMIT $3
  )
  SELECT r.id,r.title,r.text,r.url,r.source,r.metadata,r.summary,r.extraction,r.analyzed,l.metadata AS market,
      CASE WHEN octet_length(mapped.record::text)<=16384 THEN mapped.record END AS record,
      coalesce(octet_length(mapped.record::text)>16384,false) AS record_oversize
    FROM selected r LEFT JOIN listing l ON l.source=r.source AND l.product=r.product
      AND l.country IS NOT DISTINCT FROM r.metadata->>'country'
    LEFT JOIN research.artifacts a ON $4::boolean AND a.id=r.id AND a.workspace_id=$1 AND a.project_id=$2
    LEFT JOIN LATERAL (
      SELECT jsonb_object_agg(field->>'as', a.inline_payload #> string_to_array(field->>'path','.')) AS record
      FROM jsonb_array_elements($5::jsonb) AS field
    ) mapped ON $4::boolean
    ORDER BY r.captured_at DESC,r.id`,[workspaceId,projectId,maximum+1,projected,JSON.stringify(fields)]);
  const truncated=rows.length>maximum;
  const dataset:Row[]=rows.slice(0,maximum).map(r=>{
    if (r.record_oversize) throw new Error("dataset_source_fields_too_large");
    const review=readReviewEvidence(r.extraction);
    const market=r.market??r.metadata;
    const product=r.metadata.package_id??r.metadata.track_id??null;
    const app=r.metadata.app_name??r.market?.app_name??null;
    const custom=r.extraction && typeof r.extraction==="object" && "status" in r.extraction && r.extraction.status==="succeeded" && "output" in r.extraction
       ? z.json().safeParse(r.extraction.output):null;
    // Limit the generic extraction surface; a single oversized custom result
    // must not dominate the bounded preview request.
    const extraction=review ?? (custom?.success&&JSON.stringify(custom.data).length<=8000?custom.data:null);
    return {id:r.id,title:r.title,text:r.text??null,source:r.source,url:r.url,summary:r.summary?.slice(0,1000)??null,
      analyzed:r.analyzed,product,app,review:review??null,extraction,
      ...(projected ? { record: r.record } : {}),
      metadata:r.metadata,market:{rating:market.app_rating??market.rating??null,
        ratingCount:market.app_rating_count??market.rating_count??null,
        downloadsLowerBound:r.source==="google-play"?(market.downloads_lower_bound??null):null,
        audienceMeasure:r.source==="apple-app-store"?"rating-count-proxy":r.source==="google-play"?"download-band":null},
      evidenceIds:[r.id]};
  });
  return {dataset,truncated};
}

/** SQL performs aggregation, using bound JSON data instead of user SQL. */
export async function groupRecords(client:QueryClient,rows:Row[],fields:z.infer<typeof stage>["groupBy"]):Promise<Row[]> {
  const inputs=rows.flatMap(row=>{
    const keys=fields.map(f=>get(row,f.field));
    // Missing, null, empty or structured values cannot create a recurring group.
    if(keys.some(k=>k===undefined||k===null||k===""||typeof k==="object"))return [];
    return [{key:Object.fromEntries(fields.map((f,i)=>[f.as,keys[i]])),evidence:Array.isArray(row.evidenceIds)?row.evidenceIds:[]}];
  });
  if(!inputs.length)return [];
  const result=await client.query<{key:Row;count:number;evidence_ids:Json[]}>(
    `WITH members AS (SELECT value->'key' AS group_key,value->'evidence' AS evidence
      FROM jsonb_array_elements($1::jsonb)), counts AS (
      SELECT group_key,count(*)::int AS count FROM members GROUP BY group_key
    ), distinct_evidence AS (
      SELECT DISTINCT group_key,x FROM members CROSS JOIN LATERAL jsonb_array_elements(evidence) x
    ), ranked_evidence AS (
      SELECT group_key,x,row_number() OVER (PARTITION BY group_key ORDER BY x) AS position FROM distinct_evidence
    ), sample AS (
      SELECT group_key,jsonb_agg(x ORDER BY x) AS evidence_ids FROM ranked_evidence WHERE position<=20 GROUP BY group_key
    ) SELECT c.group_key AS key,c.count,coalesce(s.evidence_ids,'[]'::jsonb) AS evidence_ids FROM counts c LEFT JOIN sample s USING(group_key)
       ORDER BY count DESC,c.group_key`,[JSON.stringify(inputs)]);
  return result.rows.map(r=>({group:r.key,count:r.count,evidenceIds:r.evidence_ids}));
}

export type Stage=z.infer<typeof stage>;
export function filterDataset(s:Stage,input:Row[],list: "passed" | "failed" = "passed"){
  return input.filter(row=>{
    const passed = !s.rules.conditions.length || (s.rules.match === "all"
      ? s.rules.conditions.every(rule => matches(row, rule))
      : s.rules.conditions.some(rule => matches(row, rule)));
    return list === "passed" ? passed : !passed;
  });
}

export function selectDataset(
  definition: DatasetDefinition, datasets: Record<string, Row[]>, stageId: string, list: "passed" | "failed" = "passed",
): Row[] {
  if (list === "passed") return datasets[stageId]!;
  const stage = definition.stages.find(step => step.id === stageId)!;
  return filterDataset(stage, selectDataset(definition, datasets, stage.input, stage.inputList), "failed");
}

export async function finishDatasetStage(client:QueryClient,s:Stage,inputCount:number,matched:Row[]){
  const output=s.groupBy.length?await groupRecords(client,matched,s.groupBy):matched;
  const classifications= s.ai ? matched.map(r=>(r.ai as Record<string,Json>|undefined)?.[s.id]) : [];
  const failed=classifications.filter(v=>v&&typeof v==="object"&&!Array.isArray(v)&&v.status==="failed").length;
  // Do not aggregate failed classifications as valid AI evidence.
  return {output,summary:{id:s.id,name:s.name,input:s.input,inputCount,matchedCount:matched.length,failedCount:inputCount-matched.length,outputCount:output.length,
    ...(s.ai?{aiSucceeded:matched.length-failed,aiFailed:failed,model:s.ai.model,
      aiUnlabeled:classifications.filter(v=>v&&typeof v==="object"&&!Array.isArray(v)&&v.status==="succeeded"&&v.values&&typeof v.values==="object"&&!Array.isArray(v.values)&&Object.values(v.values).every(x=>x===null)).length}:{}),
    sample:output.slice(0,3).map(r=>r.group?{group:r.group,count:r.count,evidenceIds:r.evidenceIds, ...(r.ai?{ai:r.ai}:{})}:
      {title:r.title,source:r.source,app:r.app,product:r.product,market:r.market,review:r.review,
      extraction:JSON.stringify(r.extraction??null).length<=2000?r.extraction:null,
      ...(r.record && JSON.stringify(r.record).length <= 2000 ? { record: r.record } : {}),
      ...(r.ai?{ai:r.ai}:{}),evidenceIds:r.evidenceIds}),
    ...(s.integration ? { integration: { id: s.integration.id, recordCount: output.length, delivered: 0 } } : {}),
    actions:s.outputs.map(action=>({action,recordCount:output.length,status:"preview-only"}))}};
}
export async function previewDatasetWorkflow(client:QueryClient,definition:unknown,source:Row[],truncated=false) {
  const pipeline=datasetDefinition.parse(definition);
  if(pipeline.stages.some(s=>s.ai))throw new Error("Save and run AI workflows in the background.");
  if(source.length>maximum)throw new Error("Dataset exceeds preview limit");
  const datasets: Record<string, Row[]> = { project: source };
  const stages=[];
  for(const s of pipeline.stages){
    const input=selectDataset(pipeline,datasets,s.input,s.inputList);
    const filtered=filterDataset(s,input);
    const {output,summary}=await finishDatasetStage(client,s,input.length,filtered);
    datasets[s.id]=output;
    stages.push(summary);
  }
  const input = pipeline.then?.input;
  const handoff = input ? {
    status: "preview-only",
    recordCount: input.source === "project" ? source.length : input.source === "stage"
      ? selectDataset(pipeline, datasets, input.stageId, input.list).length : null,
  } : undefined;
  return {inputCount:source.length,analyzedCount:source.filter(r=>r.analyzed===true).length,truncated,stages,handoff};
}
