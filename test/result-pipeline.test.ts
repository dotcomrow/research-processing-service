import assert from "node:assert/strict";
import test from "node:test";
import { previewNotification, previewResultPipeline } from "../src/result-pipeline.js";

const sample = {
  pipeline: {
    version: 1,
    trigger: "research.processing.succeeded",
    when: { match: "all", conditions: [{ path: ["confidence"], operator: "atLeast", value: 0.8 }] },
    steps: [
      { id: "format", action: "map", inputs: {
        title: { reference: { from: "result", path: ["title"] } },
        template: { literal: "weekly-signal" }
      } },
      { id: "classify", action: "webhook", inputs: {
        title: { reference: { from: "format", path: ["title"] } }
      } },
      { id: "mail", action: "email", inputs: {
        template: { reference: { from: "format", path: ["template"] } },
        category: { reference: { from: "classify", path: ["category"] } }
      } }
    ]
  },
  result: { title: "Demand for offline sync", confidence: 0.92 },
  sampleOutputs: { classify: { category: "feature-demand" } }
};

test("maps a result and passes simulated action outputs to later inputs", () => {
  const preview = previewResultPipeline(sample);
  assert.equal(preview.matched, true);
  assert.deepEqual(preview.steps.map((step) => step.status), ["computed", "simulated", "simulated"]);
  assert.deepEqual(preview.steps[2]?.inputs, { template: "weekly-signal", category: "feature-demand" });
});

test("a low-confidence result produces no action inputs", () => {
  const preview = previewResultPipeline({ ...sample, result: { confidence: 0.6 } });
  assert.equal(preview.matched, false);
  assert.deepEqual(preview.steps, []);
});

test("rejects forward references and missing simulated action fields", () => {
  const invalid = structuredClone(sample);
  invalid.pipeline.steps.reverse();
  assert.throws(() => previewResultPipeline(invalid), /earlier step/);
  assert.throws(() => previewResultPipeline({ ...sample, sampleOutputs: {} }), /classify.category/);
});

test("a missing field does not match and a zero threshold is inclusive", () => {
  const input = structuredClone(sample);
  input.pipeline.when.conditions = [{ path: ["confidence"], operator: "atLeast", value: 0 }];
  assert.equal(previewResultPipeline({ ...input, result: { ...sample.result, confidence: 0 } }).matched, true);
  assert.equal(previewResultPipeline({ ...input, result: { title: sample.result.title } }).matched, false);
});

test("rejects extra sample outputs and blocks inherited properties as inputs", () => {
  assert.throws(() => previewResultPipeline({ ...sample, sampleOutputs: { invented: {} } }), /matching action step/);
  const invalid = structuredClone(sample);
  const title = invalid.pipeline.steps[0]?.inputs.title;
  assert.ok(title?.reference);
  title.reference.path = ["constructor"];
  assert.throws(() => previewResultPipeline(invalid), /result.constructor/);
});

test("the live pilot permits mappings followed by one notification", () => {
  const pipeline = {
    ...sample.pipeline,
    steps: [
      sample.pipeline.steps[0],
      { id: "notify", action: "notify", inputs: {
        subject: { reference: { from: "format", path: ["title"] } },
        body: { literal: "Research result matched." }
      } }
    ]
  };
  assert.deepEqual(previewNotification(pipeline, sample.result).message, {
    subject: sample.result.title, body: "Research result matched."
  });
  assert.equal(previewNotification(pipeline, { ...sample.result, confidence: 0.7 }).message, null);
  assert.throws(() => previewNotification(sample.pipeline, sample.result), /End the pipeline with one notification/);
});
