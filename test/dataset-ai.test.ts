import assert from "node:assert/strict";
import test from "node:test";
import type { PoolClient } from "pg";
import { PGlite } from "@electric-sql/pglite";
import { aiDefinition, inferDatasetBatch, inferDatasetBatchPartial, failedDatasetBatch, type Infer } from "../src/dataset-ai.js";
import { datasetConfiguration, datasetDefinition, previewDatasetWorkflow, selectDataset, type Row } from "../src/dataset-workflow.js";
process.env.DB_HOST ??= "localhost";
process.env.DB_USER ??= "fixture";
process.env.DB_PASSWORD ??= "";
process.env.KAFKA_BROKERS ??= "localhost:9092";
const { initializeRun, stepDatasetRun, summarizeRun, progress, datasetFailureCode, queueDatasetHandoff }=await import("../src/dataset-run.js");
const ai=aiDefinition.parse({model:"qwen3:14b",instruction:"Classify the text",inputFields:["text"],batchSize:5,requireEvidence:true,
  fields:[{name:"stance",type:"enum",values:["problem","benefit"]},{name:"issue",type:"enum",values:["auth","schedule","none"]}]});
function mock(body:Record<string,unknown>){
  assert.equal(body.model,"qwen3:14b");
  assert.equal(body.think,false);
  assert.equal(body.stream,false);
  assert(!("tools" in body));
  const messages=body.messages as {content:string}[];
  const input=JSON.parse(messages[1]!.content) as {records:{id:string;input:{text:string}}[]};
  return {done:true,message:{content:JSON.stringify({records:input.records.map(r=>({
      id:r.id,values:{stance:r.input.text.startsWith("Works")?"benefit":"problem",
        issue:r.input.text.startsWith("Cannot sign in")?"auth":r.input.text.startsWith("Cannot see shifts")?"schedule":"none"},evidenceQuote:r.input.text
    }))})}};
}
test("300 records traverse AI, deterministic filters, SQL grouping, and a second AI stage after persisted checkpoints",async t=>{
  const db=new PGlite();t.after(()=>db.close());
  const client=db as unknown as Parameters<typeof stepDatasetRun>[0];
  const make=(id:string,input:string,extra:object={})=>({id,name:id,input,rules:{match:"all",conditions:[]},groupBy:[],outputs:[],...extra});
  const definition=datasetDefinition.parse({version:1,stages:[
    make("classify","project",{ai}),
    make("complaints","classify",{rules:{match:"all",conditions:[{field:"ai.classify.values.stance",operator:"equals",value:"problem"}]}}),
    make("groups","complaints",{groupBy:[{field:"app",as:"app"},{field:"ai.classify.values.issue",as:"issue"}]}),
    make("recurring","groups",{rules:{match:"all",conditions:[{field:"count",operator:"atLeast",value:3}]},outputs:["notification"]}),
    make("verify","classify",{ai:{...ai,instruction:"Independently classify original text",batchSize:8}}),
  ]});
  const rows:Row[]=Array.from({length:300},(_,i)=>({id:"review-"+i,app:"app-"+(i%10),text:(i%3===0?"Cannot sign in":i%3===1?"Cannot see shifts":"Works well")+" "+i,evidenceIds:["review-"+i],analyzed:true}));
  let state=initializeRun(rows,false);let calls=0;
  const infer:Infer=async body=>{calls++;return mock(body);};
  while(state.stageIndex<definition.stages.length){
    state=JSON.parse(JSON.stringify(await stepDatasetRun(client,definition,state,infer)));
    assert(calls<110);
  }
  assert.equal(calls,98);
  assert.equal(state.calls,98);
  assert.equal(state.datasets.classify!.length,300);
  assert.equal(state.datasets.verify!.length,300);
  const summary=summarizeRun(state);
  assert.deepEqual(summary.stages.map(s=>s.outputCount),[300,200,20,20,300]);
  assert.equal(summary.stages[0]!.aiSucceeded,300);
  assert.equal(summary.stages[0]!.aiFailed,0);
  assert.equal(summary.stages[4]!.aiSucceeded,300);
  assert.equal(summary.stages[3]!.actions[0]!.status,"preview-only");
  assert.equal(state.datasets.groups!.reduce((sum,r)=>sum+Number(r.count),0),200);
  assert.equal(new Set(state.datasets.classify!.map(r=>r.id)).size,300);
});
test("schema checks reject wrong IDs, invented quotes, missing evidence, invalid enum, and cloud models",async()=>{
  const rows=[{id:"a",text:"Cannot sign in"},{id:"b",text:"Works well"}];
  for(const change of [
    (r:any[])=>{r[0].id="r2";},
    (r:any[])=>{r[0].evidenceQuote="I paid";},
    (r:any[])=>{r[0].evidenceQuote=null;},
    (r:any[])=>{r[0].values.issue="invented";},
    (r:any[])=>{r.pop();},
  ]){
    await assert.rejects(()=>inferDatasetBatch(rows,"classify",ai,async body=>{
      const reply=mock(body);const result=JSON.parse(reply.message.content);change(result.records);reply.message.content=JSON.stringify(result);return reply;
    }));
  }
  assert.equal(aiDefinition.safeParse({...ai,model:"gpt-4.1"}).success,false);
});
test("retry is bounded; failed records retain IDs and explicit null outputs",async t=>{
  const db=new PGlite();t.after(()=>db.close());
  const client=db as unknown as Parameters<typeof stepDatasetRun>[0];
  const d=datasetDefinition.parse({version:1,stages:[{id:"classify",name:"Classify",input:"project",rules:{match:"all",conditions:[]},groupBy:[],outputs:[],ai}]});
  let state=initializeRun([{id:"a",text:"Cannot log in"},{id:"b",text:"Works well"}],false);
  let calls=0;while(state.stageIndex<1){state=await stepDatasetRun(client,d,state,async()=>{calls++;throw Error("invalid");});}
  assert.equal(calls,2);
  assert.equal(state.summaries[0]!.aiFailed,2);
  assert.equal(state.summaries[0]!.aiSucceeded,0);
  assert.deepEqual(state.datasets.classify!.map(r=>r.id),["a","b"]);
  const output=state.datasets.classify![0]!.ai as any;
  assert.equal(output.classify.status,"failed");assert.equal(output.classify.values.stance,null);
});
test("live progress separates validated, unknown and failed records, and exposes only bounded error codes",async()=>{
  const d=datasetDefinition.parse({version:1,stages:[{id:"classify",name:"Classify",input:"project",rules:{match:"all",conditions:[]},groupBy:[],outputs:[],ai:{...ai,batchSize:1}}]});
  let state=initializeRun([{id:"a",text:"Cannot sign in"},{id:"b",text:"Works well"},{id:"c",text:"Unknown"}],false);
  const client={} as Parameters<typeof stepDatasetRun>[0];
  const check=()=>progress(state,d);
  assert.equal(check().total,3);assert.equal(check().processed,0);
  state=await stepDatasetRun(client,d,state,async body=>mock(body));
  assert.equal(check().aiSucceeded,1);assert.equal(check().aiFailed,0);
  // The first attempt may fail transiently; it cannot increment completed records.
  state=await stepDatasetRun(client,d,state,async()=>{throw Error("dataset_ai_timeout");});
  assert.equal(check().processed,1);assert.equal(check().attempt,1);assert.equal(check().lastBatchError?.code,"dataset_ai_timeout");
  // Retry failure is terminal for this row. Persist a bounded code, never provider text.
  state=await stepDatasetRun(client,d,state,async()=>{throw Error("private review text must never leave the worker");});
  assert.equal(check().processed,2);assert.equal(check().aiFailed,1);assert.equal(check().lastBatchError?.code,"dataset_ai_unknown");
  assert.equal(JSON.stringify(state).includes("private review text must never leave the worker"),false);
  assert.equal(check().lastBatchError?.attempt,2);
  state=await stepDatasetRun(client,d,state,async()=>({done:true,message:{content:JSON.stringify({records:[{id:"r1",values:{stance:null,issue:null},evidenceQuote:null}]})}}));
  assert.equal(check().processed,3);assert.equal(check().aiSucceeded,2);assert.equal(check().aiUnlabeled,1);assert.equal(check().aiFailed,1);
  assert.equal(datasetFailureCode(Error("dataset_ai_http_503")),"dataset_ai_http_503");
  assert.equal(datasetFailureCode(Error("dataset_ai_http_503 secret")),"dataset_ai_unknown");
  assert.equal(datasetFailureCode(new SyntaxError("sensitive JSON")),"dataset_ai_invalid_json");
});
test("invalid evidence is isolated to the affected records; correct siblings survive",async()=>{
  const rows:Row[]=[{id:"a",text:"Cannot sign in"},{id:"b",text:"Works well"},{id:"c",text:"Cannot see shifts"},{id:"d",text:"Works well today"}];
  const results=await inferDatasetBatchPartial(rows,"classify",ai,async body=>{
    const reply=mock(body);const parsed=JSON.parse(reply.message.content);
    parsed.records[1].evidenceQuote=null;
    parsed.records[2].evidenceQuote="invented quote";
    reply.message.content=JSON.stringify(parsed);return reply;
  });
  assert.deepEqual(results.map(r=>r.failure),[undefined,"missing_evidence","ungrounded_quote",undefined]);
  assert.deepEqual(results.map(r=>(r.row.ai as any).classify.status),["succeeded","failed","failed","succeeded"]);
  assert.equal((results[1]!.row.ai as any).classify.values.stance,null);
  assert.deepEqual(results.map(r=>r.row.id),rows.map(r=>r.id));
});
test("partial and legacy failed rows are repaired individually from durable state before downstream stages",async()=>{
  const d=datasetDefinition.parse({version:1,stages:[
    {id:"classify",name:"Classify",input:"project",rules:{match:"all",conditions:[]},groupBy:[],outputs:[],ai},
    {id:"downstream",name:"Downstream",input:"classify",rules:{match:"all",conditions:[]},groupBy:[],outputs:[]},
  ]});
  const rows:Row[]=[{id:"a",text:"Cannot sign in"},{id:"b",text:"Works well"},{id:"c",text:"Cannot see shifts"}];
  let state=initializeRun(rows,false);const client={} as Parameters<typeof stepDatasetRun>[0];
  // Simulate a pre-PR checkpoint with one failed row and one valid row.
  const valid=await inferDatasetBatch([rows[0]!],"classify",ai,async body=>mock(body));
  state.working=[valid[0]!,...failedDatasetBatch([rows[1]!],"classify",ai),rows[2]!];state.offset=2;state.calls=2;
  const requested:string[][]=[];
  const infer:Infer=async body=>{
    const msg=(body.messages as {content:string}[])[1]!;
    const records=JSON.parse(msg.content).records as {input:{text:string}}[];
    requested.push(records.map(r=>r.input.text));
    const reply=mock(body);
    if(requested.length===1){const parsed=JSON.parse(reply.message.content);parsed.records[0].evidenceQuote=null;reply.message.content=JSON.stringify(parsed);}
    return reply;
  };
  const originalId=state.runId;
  state=JSON.parse(JSON.stringify(await stepDatasetRun(client,d,state,infer)));
  assert.equal(progress(state,d).aiFailed,2);assert.equal(progress(state,d).aiSucceeded,1);
  assert.equal(progress(state,d).repairPending,2);assert.equal(state.offset,3);
  while(state.stageIndex<d.stages.length)state=JSON.parse(JSON.stringify(await stepDatasetRun(client,d,state,infer)));
  assert.deepEqual(requested,[["Cannot see shifts"],["Works well"],["Cannot see shifts"]]);
  assert.equal(state.runId,originalId);assert.equal(state.summaries[0]!.aiSucceeded,3);assert.equal(state.summaries[0]!.aiFailed,0);
  assert.deepEqual(state.datasets.downstream!.map(r=>r.id),rows.map(r=>r.id));
});
test("a failed single-row repair is terminal and does not consume downstream reserved calls",async()=>{
  const d=datasetDefinition.parse({version:1,stages:[{id:"classify",name:"Classify",input:"project",rules:{match:"all",conditions:[]},groupBy:[],outputs:[],ai}]});
  const client={} as Parameters<typeof stepDatasetRun>[0];let state=initializeRun([{id:"a",text:"Cannot sign in"}],false);
  let calls=0;
  const infer:Infer=async body=>{calls++;const reply=mock(body);const parsed=JSON.parse(reply.message.content);parsed.records[0].evidenceQuote=null;reply.message.content=JSON.stringify(parsed);return reply;};
  while(state.stageIndex<d.stages.length)state=JSON.parse(JSON.stringify(await stepDatasetRun(client,d,state,infer)));
  assert.equal(calls,2);assert.equal(state.summaries[0]!.aiFailed,1);
  assert.equal((state.datasets.classify![0]!.ai as any).classify.repairAttempted,true);
  assert.equal((state.datasets.classify![0]!.ai as any).classify.values.stance,null);
  const future=datasetDefinition.parse({version:1,stages:[d.stages[0],{...d.stages[0],id:"verify",input:"classify"}]});
  state=initializeRun([{id:"a",text:"Cannot sign in"}],false);state.working=failedDatasetBatch(state.datasets.project!,"classify",ai,"missing_evidence");state.offset=1;state.calls=598;
  state=await stepDatasetRun(client,future,state,async()=>{throw Error("must not use the reserved budget");});
  assert.equal(state.stageIndex,1);assert.equal(state.calls,598);
});
test("queued workflow requires current revision and paged results stay owner/project/channel scoped",async t=>{
  const db=new PGlite();t.after(()=>db.close());
  const client=db as unknown as import("pg").PoolClient;
  const {queueDatasetRun,readDatasetResults}=await import("../src/dataset-workflow-store.js");
  await db.exec(`CREATE SCHEMA research;
    CREATE TABLE research.dataset_workflows(id text,workspace_id text,project_id text,principal_id text,release_channel text,
      name text,revision int,definition jsonb,schedule text,next_run_at timestamptz,last_run_at timestamptz,last_run jsonb,last_error text,
      run_status text,run_progress jsonb,run_state jsonb,run_requested boolean,updated_at timestamptz);
    INSERT INTO research.dataset_workflows(id,workspace_id,project_id,principal_id,release_channel,name,revision,run_status,run_requested)
      VALUES('f','w','p','owner','preview','test',2,'idle',false);`);
  const scope={workspaceId:"w",projectId:"p"};
  await assert.rejects(()=>queueDatasetRun(client,scope,"owner","preview",1));
  await assert.rejects(()=>queueDatasetRun(client,scope,"stranger","preview",2));
  await assert.rejects(()=>queueDatasetRun(client,scope,"owner","production",2));
  const queued=await queueDatasetRun(client,scope,"owner","preview",2);
  assert.equal((queued.datasetWorkflow as any).run_status,"queued");
  const duplicate=await queueDatasetRun(client,scope,"owner","preview",2);
  assert.equal((duplicate.datasetWorkflow as any).run_status,"queued");
  const dataset=Array.from({length:21},(_,i)=>({id:"a"+i,text:"Text "+i,ai:{classify:{status:"succeeded",values:{stance:"benefit"}}}}));
  await db.query("UPDATE research.dataset_workflows SET run_status='succeeded',run_state=$1::jsonb",[JSON.stringify({datasets:{classify:dataset,project:dataset}})]);
  const result=await readDatasetResults(client,scope,"owner","preview",{stageId:"classify",offset:10}) as any;
  assert.equal(result.total,21);assert.equal(result.records.length,10);assert.equal(result.records[0].id,"a10");
  for(const [s,p,c,id] of [[scope,"stranger","preview","classify"],[scope,"owner","production","classify"],
    [{workspaceId:"w",projectId:"other"},"owner","preview","classify"],[scope,"owner","preview","project"]] as const){
    assert.deepEqual(await readDatasetResults(client,s,p,c,{stageId:id,offset:0}),{total:0,records:[]});
  }
});

const spanAi=aiDefinition.parse({
  model:"qwen3:14b",instruction:"Classify complaints",inputFields:["text","title"],batchSize:8,
  profile:"review-classification",evidenceMode:"span",requireEvidence:true,repairBatchSize:4,
  fields:[{name:"stance",type:"enum",values:["problem","mixed","benefit","neutral"]},
    {name:"issue",type:"enum",values:["schedule","auth","alerts","performance","navigation","sync","timekeeping","payroll","billing","privacy","support","availability","other","none"]}]
});
const paymentSpan=aiDefinition.parse({...spanAi,profile:"review-payment",fields:[{name:"payment",type:"enum",values:["explicitly_paid","not_established","unclear"]}]});
type SpanRecord={id:string;spans:{id:string;field:string;text:string}[];repairReason?:string};
const spanRecords=(body:Record<string,unknown>):SpanRecord[]=>JSON.parse((body.messages as {content:string}[])[1]!.content).records;
const envelope=(records:unknown[])=>({done:true,message:{content:JSON.stringify({records})}});
test("span selection preserves actual source offsets and rejects foreign spans, incomplete and inconsistent labels",async()=>{
  const rows:Row[]=[
    {id:"a",text:"  Fast to load! Can't sign in. 😞",title:"Login"},
    {id:"b",text:"Cannot see shifts"},
    {id:"c",text:"Works well"},
    {id:"d",text:"Takes forever"},
    {id:"e",text:"Version 3.0"}
  ];
  const results=await inferDatasetBatchPartial(rows,"classify",spanAi,async body=>{
    const records=spanRecords(body);const [a,b,c,d,e]=records;
    assert(records.every(r=>r.spans.every(x=>x.id.startsWith(r.id+"s"))));
    assert(!JSON.stringify(body.format).includes("evidenceQuote"));
    return envelope([
      {id:a!.id,values:{stance:"mixed",issue:"auth"},evidenceId:a!.spans.find(x=>x.text==="Can't sign in.")!.id},
      {id:b!.id,values:{stance:"problem",issue:"schedule"},evidenceId:a!.spans[0]!.id},
      {id:c!.id,values:{stance:"benefit",issue:"auth"},evidenceId:c!.spans[0]!.id},
      {id:d!.id,values:{stance:null,issue:null},evidenceId:null},
      {id:e!.id,values:{stance:"neutral",issue:"none"},evidenceId:null}
    ]);
  });
  assert.deepEqual(results.map(r=>r.failure),[undefined,"invalid_span","inconsistent_labels","missing_classification",undefined]);
  const first=(results[0]!.row.ai as any).classify;
  assert.equal(first.evidenceQuote,"Can't sign in.");
  assert.equal(String(rows[0]!.text).slice(first.evidenceSpan.start,first.evidenceSpan.end),first.evidenceQuote);
  assert.equal(aiDefinition.safeParse({...spanAi,requireEvidence:false}).success,false);
  assert.equal(aiDefinition.safeParse({...spanAi,evidenceMode:"quote"}).success,false);
  assert.equal(aiDefinition.safeParse({...spanAi,fields:ai.fields}).success,false);
});
test("payment absence is a real negative result, but positive or unclear claims require owned evidence",async()=>{
  const results=await inferDatasetBatchPartial([{id:"a",text:"Happy with my shifts."},{id:"b",text:"I paid for the subscription."},{id:"c",text:"I want to pay."}],"pay",paymentSpan,async body=>{
    const [a,b,c]=spanRecords(body);
    return envelope([
      {id:a!.id,values:{payment:"not_established"},evidenceId:null},
      {id:b!.id,values:{payment:"explicitly_paid"},evidenceId:b!.spans[0]!.id},
      {id:c!.id,values:{payment:"explicitly_paid"},evidenceId:null}
    ]);
  });
  assert.deepEqual(results.map(r=>r.failure),[undefined,undefined,"missing_evidence"]);
  assert.equal((results[0]!.row.ai as any).pay.values.payment,"not_established");
});
test("299 unique review fixtures, all six stages, targeted batched repairs, timing and exact SQL recurrence after checkpoints",async t=>{
  const db=new PGlite();t.after(()=>db.close());
  const client=db as unknown as Parameters<typeof stepDatasetRun>[0];
  const make=(id:string,input:string,extra:object={})=>({id,name:id,input,rules:{match:"all",conditions:[]},groupBy:[],outputs:[],...extra});
  const d=datasetDefinition.parse({version:1,maxAiCalls:400,maxRunMinutes:1440,stages:[
    make("classify","project",{ai:spanAi}),
    make("payment","classify",{ai:paymentSpan}),
    make("paid","payment",{rules:{match:"all",conditions:[{field:"ai.payment.values.payment",operator:"equals",value:"explicitly_paid"}]}}),
    make("complaints","classify",{rules:{match:"any",conditions:[{field:"ai.classify.values.stance",operator:"equals",value:"problem"},{field:"ai.classify.values.stance",operator:"equals",value:"mixed"}]}}),
    make("groups","complaints",{groupBy:[{field:"source",as:"store"},{field:"app",as:"app"},{field:"ai.classify.values.issue",as:"issue"}]}),
    make("recurring","groups",{rules:{match:"all",conditions:[{field:"count",operator:"atLeast",value:3}]}})
  ]});
  const rows:Row[]=Array.from({length:299},(_,i)=>({id:"review-"+i,source:"apple-app-store",app:"app-"+i%10,title:"Review "+i,
    text:(i%3===0?"Cannot sign in":i%3===1?"Cannot see shifts":"Works well")+(i===0?". I paid for the subscription.":"."),evidenceIds:["review-"+i]}));
  let state=initializeRun(rows,false);
  let initial=0,repairs=0;
  const infer:Infer=async body=>{
    const records=spanRecords(body);
    const payment=((body.messages as {content:string}[])[0]!.content).includes("explicitly_paid");
    const isRepair=records.some(r=>r.repairReason);
    if(isRepair){repairs++;assert(records.length<=4);assert(records.every(r=>r.repairReason==="inconsistent_labels"));}
    else initial++;
    return envelope(records.map(r=>{
      const txt=r.spans.find(x=>x.field==="text")!;
      const number=Number(r.spans.find(x=>x.field==="title")!.text.split(" ")[1]);
      if(payment){const paid=r.spans.find(x=>x.text.includes("I paid"));return {id:r.id,values:{payment:paid?"explicitly_paid":"not_established"},evidenceId:paid?.id??null};}
      const problem=txt.text.startsWith("Cannot");
      const issue=problem?(txt.text.includes("sign in")?"auth":"schedule"):"none";
      const corrupt=number%7===0&&!isRepair;
      return {id:r.id,values:{stance:problem?"problem":"benefit",issue:corrupt?(problem?"none":"auth"):issue},evidenceId:txt.id};
    }));
  };
  while(state.stageIndex<d.stages.length)state=JSON.parse(JSON.stringify(await stepDatasetRun(client,d,state,infer)));
  assert.equal(initial,76);assert.equal(repairs,11);
  assert.equal(state.calls,87);
  const summary=summarizeRun(state);
  assert.deepEqual(summary.stages.map(s=>s.outputCount),[299,299,1,200,20,20]);
  assert.equal(summary.stages[0]!.aiFailed,0);
  assert.equal(summary.stages[0]!.aiMetrics?.repairRows,43);
  assert.equal(summary.stages[0]!.aiMetrics?.repairCalls,11);
  assert.equal(summary.stages[1]!.aiMetrics?.repairCalls,0);
  assert.equal(summary.stages[1]!.aiMetrics?.initialCalls,38);
  assert.equal(summary.stages[0]!.aiUnlabeled,0);
  assert(summary.durationMs>=0);
  assert.equal(state.datasets.classify!.filter(r=>(r.ai as any).classify.repairAttempted).length,43);
});
test("repair limit zero and run model-call cap are enforced",async()=>{
  const d=datasetDefinition.parse({version:1,maxAiCalls:1,stages:[{
    id:"classify",name:"Classify",input:"project",rules:{match:"all",conditions:[]},groupBy:[],outputs:[],ai:{...spanAi,repairLimit:0}
  }]});
  const client={} as Parameters<typeof stepDatasetRun>[0];
  let state=initializeRun([{id:"a",text:"Cannot sign in"}],false);
  state=await stepDatasetRun(client,d,state,async body=>envelope(spanRecords(body).map(r=>({id:r.id,values:{stance:"problem",issue:"none"},evidenceId:r.spans[0]!.id}))));
  state=await stepDatasetRun(client,d,state,async()=>{throw Error("must not repair");});
  assert.equal(state.stageIndex,1);assert.equal(state.calls,1);assert.equal(state.summaries[0]!.aiFailed,1);
  assert.equal(datasetDefinition.safeParse({...d,maxAiCalls:601}).success,false);
});
test("empty input cannot erase readable siblings in span mode",async()=>{
  const rows:Row[]=[{id:"a",text:"Cannot sign in"},{id:"b",text:"  ",title:null},{id:"c",text:"Works"}];
  const result=await inferDatasetBatchPartial(rows,"classify",spanAi,async body=>{
    const records=spanRecords(body);assert.equal(records.length,2);
    return envelope(records.map((r,i)=>({id:r.id,values:{stance:i?"benefit":"problem",issue:i?"none":"auth"},evidenceId:r.spans[0]!.id})));
  });
  assert.deepEqual(result.map(r=>r.row.id),["a","b","c"]);
  assert.deepEqual(result.map(r=>r.failure),[undefined,"missing_input",undefined]);
});

const workspaceId = "11111111-1111-4111-8111-111111111111";
const originId = "22222222-2222-4222-8222-222222222222";
const targetId = "33333333-3333-4333-8333-333333333333";
const projectId = "44444444-4444-4444-8444-444444444444";
const key = { id: originId, workspaceId, channel: "preview" } as const;

const ruleStage = {
  id: "rules", name: "Rating rules", input: "project", rules: {
    match: "all", conditions: [{ field: "rating", operator: "lessThan", value: 3.5 }],
  },
  groupBy: [], outputs: [],
};
const rejectedStage = { id: "review", name: "Inspect failed rules", input: "rules", inputList: "failed",
  rules: { match: "all", conditions: [] }, groupBy: [], outputs: [] };
const definition = datasetDefinition.parse({
  version: 1, stages: [ruleStage, rejectedStage],
  then: { workflowId: targetId, revision: 4, input: { source: "stage", stageId: "rules", list: "failed" } },
});
const rows: Row[] = [{ id: "match", rating: 3.4 }, { id: "equal", rating: 3.5 }, { id: "unknown", rating: null }];

test("configurations validate reusable integration bindings without saving or dispatching", () => {
  const configuration = {
    kind: "signal.dataset-workflow", version: 1, name: "Portable workflow", schedule: "manual", definition,
    integrationBindings: [{ stageId: "review", name: "Catalog writer", fields: ["id", "rating"] }],
  };
  assert.equal(datasetConfiguration.safeParse(configuration).success, true);
  assert.equal(datasetConfiguration.safeParse({ ...configuration, integrationBindings: [
    ...configuration.integrationBindings, { stageId: "missing", name: "Example", fields: ["id"] },
  ] }).success, false);
  assert.equal(datasetConfiguration.safeParse({
    ...configuration, schedule: "daily", definition: { ...definition, trigger: "workflow" },
  }).success, false);
});

test("preview and checkpointed runtime route failed rules to their own list", async () => {
  const client = { query: () => assert.fail("this workflow should not query or dispatch") };
  const preview = await previewDatasetWorkflow(client, definition, rows);
  assert.deepEqual(preview.stages.map(s => [s.id, s.matchedCount, s.failedCount]), [["rules", 1, 2], ["review", 2, 0]]);
  assert.deepEqual(preview.handoff, { status: "preview-only", recordCount: 2 });
  const state = initializeRun(rows, false);
  const infer = async () => assert.fail("this workflow does not use AI");
  await stepDatasetRun(client, definition, state, infer);
  await stepDatasetRun(client, definition, state, infer);
  assert.equal(state.stageIndex, 2);
  assert.deepEqual(selectDataset(definition, state.datasets, "rules"), rows.slice(0, 1));
  assert.deepEqual(selectDataset(definition, state.datasets, "review"), rows.slice(1));
});

test("a handoff waits for a busy target, queues the selected list, and preserves lineage", async t => {
  const db = new PGlite();
  t.after(() => db.close());
  const client = db as unknown as PoolClient;
  await db.exec(`
    CREATE SCHEMA research;
    CREATE TABLE research.projects (id uuid, workspace_id uuid, status text);
    CREATE TABLE research.dataset_workflows (
      id uuid PRIMARY KEY, workspace_id uuid, project_id uuid, release_channel text, principal_id text, definition jsonb,
      revision int, run_status text, run_requested boolean, run_lease_until timestamptz, last_error text, run_state jsonb,
      run_progress jsonb, updated_at timestamptz, run_lease uuid
    );
  `);
  await db.query("INSERT INTO research.projects VALUES ($1,$2,'active')", [projectId, workspaceId]);
  await db.query(`INSERT INTO research.dataset_workflows
    (id,workspace_id,project_id,release_channel,principal_id,definition,revision,run_status,run_requested)
    VALUES ($1,$2,$3,'preview','owner','{"trigger":"workflow"}',4,'running',false)`, [targetId, workspaceId, projectId]);
  const state = initializeRun(rows, false);
  const noSql = { query: () => assert.fail("no SQL grouping expected") };
  await stepDatasetRun(noSql, definition, state, async () => assert.fail("no AI expected"));
  await stepDatasetRun(noSql, definition, state, async () => assert.fail("no AI expected"));
  assert.deepEqual(await queueDatasetHandoff(client, key, "other-owner", definition, state), { status: "unavailable" });
  assert.deepEqual(await queueDatasetHandoff(client, key, "owner", definition, state), { status: "waiting" });
  await db.exec("UPDATE research.dataset_workflows SET run_status='idle'");
  const queued = await queueDatasetHandoff(client, key, "owner", definition, state);
  assert.deepEqual(queued, { status: "queued", recordCount: 2, workflowId: targetId });
  const { rows: [result] } = await db.query<{ run_status: string; run_state: typeof state }>(
    "SELECT run_status,run_state FROM research.dataset_workflows WHERE id=$1", [targetId],
  );
  assert.equal(result?.run_status, "queued");
  assert.deepEqual(result?.run_state.datasets.project, rows.slice(1));
  assert.deepEqual(result?.run_state.origin?.lineage, [originId]);
  assert.deepEqual(await queueDatasetHandoff(client, key, "owner", definition, state), { status: "waiting" });
  state.origin = { lineage: [targetId] };
  assert.deepEqual(await queueDatasetHandoff(client, key, "owner", definition, state), { status: "loop" });
});
