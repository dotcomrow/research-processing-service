import assert from "node:assert/strict";
import test from "node:test";
import { parseGeneratedJson, validateGeneratedJson } from "../src/extraction.js";
import { classifyFeedback, deterministicSummary, extractConcepts, questionTerms } from "../src/analysis.js";

test("deterministic summary is bounded", () => {
  assert.equal(deterministicSummary("Short evidence."), "Short evidence.");
  assert.ok(deterministicSummary("A sentence. ".repeat(100), 80).length <= 81);
});

test("concept extraction ranks repeated meaningful terms", () => {
  const concepts = extractConcepts("offline sync is broken; offline sync needs better conflict handling");
  assert.equal(concepts[0]?.key, "offline");
  assert.equal(concepts[0]?.count, 2);
  assert.ok(questionTerms("Which offline sync problems are most common?").includes("offline"));
});

test("feedback classification preserves multiple signals", () => {
  const result = classifyFeedback("I love the design, but it crashes and I wish it had offline sync");
  assert.ok(result.includes("strength"));
  assert.ok(result.includes("complaint"));
  assert.ok(result.includes("feature-request"));
});

test("AI extraction accepts plain or fenced JSON and rejects prose", () => {
  assert.deepEqual(parseGeneratedJson('{"problem":"export"}'), { problem: "export" });
  assert.deepEqual(parseGeneratedJson('```json\n{"priority":3}\n```'), { priority: 3 });
  assert.throws(() => parseGeneratedJson("Here is the result"), /Unexpected token|JSON/);
  assert.doesNotThrow(() => validateGeneratedJson({ problem: "export" }, { type: "object", required: ["problem"] }));
  assert.throws(() => validateGeneratedJson({}, { type: "object", required: ["problem"] }), /output\.problem is required/);
});
