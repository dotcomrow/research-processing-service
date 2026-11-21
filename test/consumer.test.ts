import assert from "node:assert/strict";
import test from "node:test";
import { processResearchMessage, withPeriodicHeartbeat } from "../src/consumer.js";

const event = Buffer.from(JSON.stringify({
  event_id: "event-1",
  event_type: "research.artifact.ingested",
  workspace_id: "workspace-1",
  project_id: "project-1",
  correlation_id: "correlation-1",
  idempotency_key: "artifact-1",
  payload: { artifact_id: "artifact-1" }
}));

test("a failed research message is recorded without rejecting the consumer", async () => {
  let recorded = false;
  let logged = false;
  await processResearchMessage(
    event,
    async () => { throw new Error("source failed"); },
    async (_event, error) => { recorded = error instanceof Error; },
    () => { logged = true; }
  );
  assert.equal(recorded, true);
  assert.equal(logged, true);
});

test("invalid JSON is isolated from the consumer", async () => {
  let handled = false;
  let logged = false;
  await processResearchMessage(
    Buffer.from("not-json"),
    async () => { handled = true; },
    async () => undefined,
    () => { logged = true; }
  );
  assert.equal(handled, false);
  assert.equal(logged, true);
});

test("long processing sends periodic Kafka heartbeats", async () => {
  let heartbeats = 0;
  await withPeriodicHeartbeat(
    () => new Promise<void>((resolve) => setTimeout(resolve, 45)),
    async () => { heartbeats += 1; },
    10
  );
  assert.ok(heartbeats >= 2);
});
