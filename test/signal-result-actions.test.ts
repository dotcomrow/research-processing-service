import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import type { PoolClient } from "pg";

process.env.DB_HOST ??= "localhost";
process.env.DB_USER ??= "fixture";
process.env.DB_PASSWORD ??= "";
process.env.KAFKA_BROKERS ??= "localhost:9092";
const { pool } = await import("../src/db.js");
const { handleSignalResultRequest, stageResultNotification } = await import("../src/signal-result-actions.js");

const scope = { workspaceId: randomUUID(), projectId: randomUUID() };
const review = {
  paymentEvidence: "yes", paidFor: "Calendar Pro", stance: "problem", problemKey: "calendar-sync",
  problem: "Delayed sync", workaround: "Refresh", outcome: "", reason: "Paying user reports a sync delay.",
  evidenceQuote: "I pay for Calendar Pro and still have to refresh to see new shifts.",
};
const extraction = { profile: "review-v1", status: "succeeded", output_format: "json", output: review };
const definition = {
  version: 1, trigger: "research.processing.succeeded",
  when: { match: "all", conditions: [
    { path: ["paymentEvidence"], operator: "equals", value: "yes" },
    { path: ["stance"], operator: "equals", value: "problem" },
    { path: ["problemKey"], operator: "contains", value: "sync" },
    { path: ["confidence"], operator: "atLeast", value: 0.8 },
  ] },
  steps: [{ id: "notify", action: "notify", inputs: {
    subject: { reference: { from: "result", path: ["paidFor"] } },
    body: { reference: { from: "result", path: ["evidenceQuote"] } },
  } }],
};

for (const channel of ["production", "preview"] as const) {
  test(`draft and automatic notifications use the same validated review fields in ${channel}`, async (t) => {
    const result = { id: randomUUID(), title: "Calendar", confidence: "0.92", source: "review", url: null,
      custom_extraction: extraction };
    const workflow = { id: randomUUID(), definition, revision: 1, principal_id: "google:tester", release_channel: channel };
    const staged: unknown[][] = [];
    const client = {
      async query(sql: string, params: unknown[]) {
        if (sql.includes("FROM research.artifact_analyses")) {
          assert.match(sql, /aa\.result->'custom_extraction'/);
          assert.deepEqual(params, [scope.workspaceId, scope.projectId, result.id]);
          return { rows: [result] };
        }
        if (sql.includes("FROM research.result_action_workflows")) return { rows: [workflow] };
        if (sql.includes("INSERT INTO research.result_action_runs")) staged.push(params.slice(7));
        return { rowCount: 1 };
      },
      release() {},
    } as unknown as PoolClient;
    t.mock.method(pool, "connect", async () => client);
    const preview = () => handleSignalResultRequest(channel, {
      spec_version: "async.request.v1", request_id: randomUUID(), client_id: workflow.principal_id,
      route: { handler: `signal-${channel}-result-actions`, operation: "preview" },
      options: { reply_topic: `signal.${channel}.result-actions.responses.v1`, expires_at: new Date(Date.now() + 60000).toISOString() },
      payload: { ...scope, resultId: result.id, definition, verified_email: "tester@example.com" },
    });
    const response = await preview();
    assert.ok("message" in response);
    assert.deepEqual(response.message, { subject: review.paidFor, body: review.evidenceQuote });
    await stageResultNotification(client, scope, result.id);
    assert.deepEqual(staged, [[review.paidFor, review.evidenceQuote, channel]]);

    result.custom_extraction = { ...extraction, profile: "custom" };
    const skipped = await preview();
    assert.ok("message" in skipped && skipped.message === null);
    await stageResultNotification(client, scope, result.id);
    assert.equal(staged.length, 1);
  });
}
