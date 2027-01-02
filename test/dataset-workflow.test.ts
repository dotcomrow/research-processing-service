import assert from "node:assert/strict";
import test from "node:test";
import { PGlite } from "@electric-sql/pglite";
import { datasetDefinition, filterDataset, loadProjectDataset, previewDatasetWorkflow, type Row } from "../src/dataset-workflow.js";
const stage=(id:string,input:string,conditions:unknown[]=[],groupBy:unknown[]=[],outputs:unknown[]=[])=>({id,name:id,input,rules:{match:"all",conditions},groupBy,outputs});
const pipeline={version:1,stages:[
 stage("market","project",[{field:"market.downloadsLowerBound",operator:"atLeast",value:1000000}]),
 stage("complaints","market",[{field:"review.stance",operator:"equals",value:"problem"}]),
 stage("grouped","complaints",[],[{field:"product",as:"product"},{field:"review.problemKey",as:"theme"}]),
 stage("recurring","grouped",[{field:"count",operator:"atLeast",value:2}],[],["notification","api"]),
 stage("other","market",[{field:"review.stance",operator:"equals",value:"benefit"}],[],["email"]),
]};
test("recursive refinement and fan-out use each previous step's actual dataset and SQL grouping",async t=>{
 const db=new PGlite(); t.after(()=>db.close());
 const client=db as unknown as Parameters<typeof previewDatasetWorkflow>[0];
 const rows=[
  ...["a","b","c"].map(id=>({id,product:"app",market:{downloadsLowerBound:1e6},review:{stance:"problem",problemKey:"login"},evidenceIds:[id]})),
  {id:"d",product:"app",market:{downloadsLowerBound:1e6},review:{stance:"benefit",problemKey:"login"},evidenceIds:["d"]},
  {id:"e",product:"app",market:{downloadsLowerBound:1e6},review:{stance:"problem",problemKey:""},evidenceIds:["e"]},
  {id:"f",product:"low",market:{downloadsLowerBound:100},review:{stance:"problem",problemKey:"login"},evidenceIds:["f"]},
  {id:"g",product:"apple",market:{downloadsLowerBound:null},review:{stance:"problem",problemKey:"login"},evidenceIds:["g"]},
 ];
 const result=await previewDatasetWorkflow(client,pipeline,rows);
 assert.deepEqual(result.stages.map(s=>[s.inputCount,s.matchedCount,s.outputCount]),[[7,5,5],[5,4,4],[4,4,1],[1,1,1],[5,1,1]]);
 assert.deepEqual(result.stages[3]?.sample[0],{group:{product:"app",theme:"login"},count:3,evidenceIds:["a","b","c"]});
 assert(result.stages.flatMap(s=>s.actions).every(a=>a.status==="preview-only"));
 assert.deepEqual(result.stages[4]?.sample[0]?.evidenceIds,["d"]);
});
test("invalid stage references, cycles, duplicate ids/aliases, unsafe paths and unbounded chains are rejected",()=>{
 for(const stages of [
  [stage("a","b"),stage("b","a")],
  [stage("project","project")],
  [stage("a","project"),stage("a","project")],
  [stage("a","project",[],[{field:"a",as:"x"},{field:"b",as:"x"}])],
  [stage("a","project",[{field:"__proto__.x",operator:"exists"}])],
  Array.from({length:13},(_,i)=>stage("s"+i,i?"s"+(i-1):"project")),
 ]) assert.equal(datasetDefinition.safeParse({version:1,stages}).success,false);
});

test("numeric bounds distinguish strict and inclusive marketplace thresholds", () => {
  const conditions = [
    { field: "market.rating", operator: "lessThan", value: 3.5 },
    { field: "market.downloadsLowerBound", operator: "greaterThan", value: 200_000 },
  ];
  const marketStage = (rules: unknown[]) => datasetDefinition.parse({
    version: 1, stages: [stage("market", "project", rules)],
  }).stages[0]!;
  const rows: Row[] = [
    { id: "match", market: { rating: 3.49, downloadsLowerBound: 200_001 } },
    { id: "rating-edge", market: { rating: 3.5, downloadsLowerBound: 200_001 } },
    { id: "download-edge", market: { rating: 3.49, downloadsLowerBound: 200_000 } },
    { id: "ambiguous-band", market: { rating: 3.49, downloadsLowerBound: 100_000 } },
    { id: "unknown-downloads", market: { rating: 3.49, downloadsLowerBound: null } },
    { id: "unknown-rating", market: { downloadsLowerBound: 500_000 } },
    { id: "text-downloads", market: { rating: 3.49, downloadsLowerBound: "500000" } },
  ];
  assert.deepEqual(filterDataset(marketStage(conditions), rows).map(row => row.id), ["match"]);
  const inclusive = marketStage([
    { ...conditions[0], operator: "atMost" },
    { ...conditions[1], operator: "atLeast" },
  ]);
  assert.deepEqual(filterDataset(inclusive, rows).map(row => row.id), ["match", "rating-edge", "download-edge"]);
  assert.throws(() => marketStage([{ ...conditions[0], value: "3.5" }]));
});
test("project dataset excludes other workspaces, deduplicates reviews, and uses current listing metrics",async t=>{
 const db=new PGlite(); t.after(()=>db.close());
 await db.exec(`CREATE SCHEMA research;
 CREATE TABLE research.source_connections(id text,workspace_id text,source_type_key text);
 CREATE TABLE research.artifacts(id text,workspace_id text,project_id text,source_connection_id text,title text,canonical_url text,source_metadata jsonb,content_sha256 text,captured_at int,published_at int,deleted_at int,body_text text,source_external_id text,inline_payload jsonb);
 CREATE TABLE research.artifact_analyses(id text,artifact_id text,workspace_id text,project_id text,analysis_type text,summary_text text,result jsonb,created_at int);
 INSERT INTO research.source_connections VALUES ('s','w','google-play'),('s2','other','google-play');`);
 const insert=async(id:string,space:string,project:string,meta:object,digest:string,time:number)=>db.query(
  "INSERT INTO research.artifacts VALUES ($1,$2,$3,$4,$1,'https://fixture.invalid',$5,$6,$7,$7,NULL,NULL,NULL,NULL)",
  [id,space,project,space==="w"?"s":"s2",JSON.stringify(meta),digest,time]);
 const common={package_id:"com.example.app",country:"us",app_name:"App"};
 await insert("old","w","p",{...common,record_kind:"listing",rating:4.1,downloads_lower_bound:500000},"l1",1);
 await insert("new","w","p",{...common,record_kind:"listing",rating:3,downloads_lower_bound:1000000},"l2",2);
 await insert("r1","w","p",{...common,record_kind:"review",review_id:"1"},"review",3);
 await insert("r2","w","p",{...common,record_kind:"review",review_id:"1"},"edited",4);
 await insert("r3","w","p",{...common,record_kind:"review",review_id:"2"},"edited",5);
 await insert("private","other","p",{...common,record_kind:"review",review_id:"3"},"secret",6);
 await insert("project2","w","p2",{...common,record_kind:"review",review_id:"4"},"secret2",7);
 const result=await loadProjectDataset(db as unknown as Parameters<typeof loadProjectDataset>[0],"w","p");
 assert.deepEqual(result.dataset.map(r=>r.id),["r3","new"]);
 assert.equal((result.dataset[0]?.market as {downloadsLowerBound:number}).downloadsLowerBound,1e6);
 assert.equal((result.dataset[0]?.market as {rating:number}).rating,3);
});

test("configured source fields preserve external identities, values, and workspace boundaries", async t => {
  const db = new PGlite();
  t.after(() => db.close());
  const client = db as unknown as Parameters<typeof loadProjectDataset>[0];
  await db.exec(`
    CREATE SCHEMA research;
    CREATE TABLE research.source_connections(id text,workspace_id text,source_type_key text);
    CREATE TABLE research.artifacts(id text,workspace_id text,project_id text,source_connection_id text,title text,
      canonical_url text,source_metadata jsonb,content_sha256 text,captured_at int,published_at int,
      deleted_at int,body_text text,source_external_id text,inline_payload jsonb);
    CREATE TABLE research.artifact_analyses(id text,artifact_id text,workspace_id text,project_id text,analysis_type text,
      summary_text text,result jsonb,created_at int);
    INSERT INTO research.source_connections VALUES ('local','w','public-api'),('foreign','other','public-api');
  `);
  async function insert(id: string, workspace: string, external: string, hash: string, capture: number, payload: object) {
    await db.query(
      `INSERT INTO research.artifacts VALUES
       ($1,$2,'p',$3,$1,NULL,'{}'::jsonb,$4,$5,NULL,NULL,'same text',$6,$7::jsonb)`,
      [id, workspace, workspace === "w" ? "local" : "foreign", hash, capture,
        external + "#sha256=" + hash.repeat(64), JSON.stringify(payload)],
    );
  }
  await insert("old", "w", "a", "a", 1, { attributes: { score: 1, label: "private field" } });
  await insert("current", "w", "a", "b", 2, { attributes: { score: 4 }, regions: [{ code: "west" }] });
  await insert("same-body", "w", "b", "b", 3, { attributes: { score: 6 } });
  await insert("foreign", "other", "c", "b", 4, { attributes: { score: 7 } });
  const mapping = [
    { path: "attributes.score", as: "score" },
    { path: "regions.0.code", as: "region" },
  ];
  const result = await loadProjectDataset(client, "w", "p", mapping);
  assert.deepEqual(result.dataset.map(row => [row.id, row.record]), [
    ["same-body", { score: 6, region: null }],
    ["current", { score: 4, region: "west" }],
  ]);
  const legacy = await loadProjectDataset(client, "w", "p");
  assert(legacy.dataset.every(row => !Object.hasOwn(row, "record")));
  await insert("oversized", "w", "d", "c", 6, { attributes: { score: "x".repeat(17_000) } });
  await assert.rejects(loadProjectDataset(client, "w", "p", mapping), /dataset_source_fields_too_large/);
});
