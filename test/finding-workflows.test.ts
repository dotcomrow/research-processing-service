import assert from "node:assert/strict";
import test from "node:test";

process.env.DB_HOST ??= "localhost";
process.env.DB_USER ??= "fixture";
process.env.DB_PASSWORD ??= "";
process.env.KAFKA_BROKERS ??= "localhost:9092";
const { refineInvestigationQuery } = await import("../src/finding-workflows.js");

test("investigation terms carry the finding query and distinct terms from the strongest evidence match", () => {
  const query = refineInvestigationQuery("Moisture cracks", "Structural framing moisture cracks");
  assert.deepEqual(new Set(query.split(" ")), new Set(["moisture", "cracks", "structural", "framing"]));
});

test("an evidence match with no additional terms preserves the original query", () => {
  assert.equal(refineInvestigationQuery("Moisture cracks", "cracks moisture"), "Moisture cracks");
});
