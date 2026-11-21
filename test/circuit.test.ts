import assert from "node:assert/strict";
import test from "node:test";
import { FailureCircuit } from "../src/circuit.js";

test("failure circuit opens for its scope and resets after cooldown", () => {
  const circuit = new FailureCircuit();
  circuit.recordFailure("artifact-summary", 100, 1_000);
  assert.equal(circuit.isOpen("artifact-summary", 1_050), true);
  assert.equal(circuit.isOpen("question-answer", 1_050), false);
  assert.equal(circuit.isOpen("artifact-summary", 1_100), false);
});

test("successful generation closes the circuit", () => {
  const circuit = new FailureCircuit();
  circuit.recordFailure("artifact-summary", 100, 1_000);
  circuit.recordSuccess("artifact-summary");
  assert.equal(circuit.isOpen("artifact-summary", 1_001), false);
});
