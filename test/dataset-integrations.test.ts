import assert from "node:assert/strict";
import test from "node:test";
import type { PoolClient } from "pg";
import { datasetDefinition, previewDatasetWorkflow, type Row } from "../src/dataset-workflow.js";
import { deliverDatasetBatch, deliverDatasetRecord, saveDatasetIntegrationInput, validDatasetIntegrations } from "../src/dataset-integrations.js";

const id = "ff7fd217-3bfd-4034-bcc1-0f0297f07384";
const integration = { id, revision: 1, fields: ["product", "market.rating", "market.downloadsLowerBound"] };
const stage = (id: string, input: string, conditions: unknown[]) => ({
  id, input, name: id, rules: { match: "all", conditions }, groupBy: [], outputs: [], integration,
});
const baseline = stage("baseline", "project", []);
const extra = stage("evidence", "baseline", [
  { field: "market.rating", operator: "lessThan", value: 3.5 },
  { field: "market.downloadsLowerBound", operator: "greaterThan", value: 200_000 },
  { field: "featureRequest", operator: "equals", value: true },
]);
const rows: Row[] = [
  { product: "match", market: { rating: 3.4, downloadsLowerBound: 500_000 }, featureRequest: true },
  { product: "rating-edge", market: { rating: 3.5, downloadsLowerBound: 500_000 }, featureRequest: true },
  { product: "unknown-downloads", market: { rating: 3.4, downloadsLowerBound: null }, featureRequest: true },
  { product: "no-review" },
];

test("preview retains all baseline inputs and only matching evidence without deliveries", async () => {
  const client = { query: () => assert.fail("ungrouped preview should issue no queries") };
  const preview = await previewDatasetWorkflow(client, { version: 1, stages: [baseline, extra] }, rows);
  assert.deepEqual(preview.stages.map(item => item.integration), [
    { id, recordCount: 4, delivered: 0 }, { id, recordCount: 1, delivered: 0 },
  ]);
  assert.deepEqual(preview.stages[1]?.sample.map(sample => "product" in sample ? sample.product : null), ["match"]);
});

test("only selected paths are sent, missing values are null, and retries keep the same key", async () => {
  const keys: string[] = [];
  const identity = { runId: "run", stageId: "baseline", index: 3 };
  const send: Parameters<typeof deliverDatasetRecord>[4] = async (url, input, key) => {
    assert.equal(url.hostname, "receiver.example.net");
    assert.deepEqual(input, {
      runId: "run", stageId: "baseline",
      record: { product: "no-review", "market.rating": null, "market.downloadsLowerBound": null },
    });
    keys.push(key);
    return { accepted: keys.length > 1 };
  };
  await assert.rejects(deliverDatasetRecord("https://receiver.example.net/records", integration, rows[3]!, identity, send),
    /integration_acknowledgement_missing/);
  await deliverDatasetRecord("https://receiver.example.net/records", integration, rows[3]!, identity, send);
  assert.deepEqual(keys, ["run:baseline:3", "run:baseline:3"]);
});

test("integration references must be current, enabled, and scoped to the owner's workspace and release", async () => {
  const definition = datasetDefinition.parse({ version: 1, stages: [baseline, extra] });
  let revision = 2;
  const client = { query: async (sql: string, values: unknown[]) => {
    assert.match(sql, /workspace_id=\$1 AND principal_id=\$2 AND release_channel=\$3\s+AND enabled/);
    assert.deepEqual(values, ["workspace", "owner", "preview", [id, id]]);
    return { rows: [{ id, revision }] };
  } } as unknown as PoolClient;
  assert.equal(await validDatasetIntegrations(client, "workspace", "owner", "preview", definition), false);
  revision = 1;
  assert.equal(await validDatasetIntegrations(client, "workspace", "owner", "preview", definition), true);
  assert.equal(saveDatasetIntegrationInput.safeParse({
    name: "Private service", endpoint: "https://receiver.cluster.local/records", enabled: true,
  }).success, false);
});

test("a rejected delivery resumes at its exact offset without resending acknowledged rows", async () => {
  const keys: string[] = [];
  let failOnce = true;
  const send: Parameters<typeof deliverDatasetRecord>[4] = async (_endpoint, _payload, key) => {
    keys.push(key);
    if (key.endsWith(":2") && failOnce) {
      failOnce = false;
      return { accepted: false };
    }
    return { accepted: true };
  };
  const endpoint = "https://receiver.example.net/records";
  const identity = { runId: "run", stageId: "baseline" };
  const interrupted = await deliverDatasetBatch(endpoint, integration, rows, 0, identity, send);
  assert.deepEqual(interrupted, { offset: 2, error: "integration_acknowledgement_missing" });
  const resumed = await deliverDatasetBatch(endpoint, integration, rows, interrupted.offset, identity, send);
  assert.deepEqual(resumed, { offset: 4 });
  assert.deepEqual(keys, ["run:baseline:0", "run:baseline:1", "run:baseline:2", "run:baseline:2", "run:baseline:3"]);
});
