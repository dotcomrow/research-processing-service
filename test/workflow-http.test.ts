import assert from "node:assert/strict";
import test from "node:test";
import { executeApiWorkflow, publicWorkflowEndpoint, selectPublicWorkflowAddress } from "../src/workflow-http.js";

const workflow = {
  version: 1, trigger: "api", inputField: "query",
  steps: [
    { action: "webhook", endpoint: "https://connector.example.net/lookup", requestField: "search" },
    { action: "map", responsePath: ["data", "items", "0", "summary"], outputField: "matchedSummary" },
  ],
};

test("maps the API input into the outbound POST and a nested response into the output", async () => {
  const output = await executeApiWorkflow(workflow, { query: "sample", ignored: "private" }, "run-id", async (endpoint, payload, key) => {
    assert.equal(endpoint.href, "https://connector.example.net/lookup");
    assert.deepEqual(payload, { search: "sample" });
    assert.equal(key, "run-id");
    return { data: { items: [{ summary: "matched", private: "excluded" }] } };
  });
  assert.deepEqual(output, { matchedSummary: "matched" });
});

test("a missing input stops dispatch and a missing response field fails the mapping", async () => {
  await assert.rejects(executeApiWorkflow(workflow, {}, "id", async () => {
    assert.fail("an invalid input must never make an outbound request");
  }), /required_input_missing/);
  await assert.rejects(executeApiWorkflow(workflow, { query: null }, "id", async () => ({
    data: { items: [] },
  })), /response_field_missing/);
});

test("a destination is rejected if any resolved address is nonpublic", () => {
  assert.equal(selectPublicWorkflowAddress(["8.8.8.8"]), "8.8.8.8");
  for (const address of ["127.0.0.1", "169.254.169.254", "10.42.0.1", "100.64.0.1", "172.16.0.1", "192.168.0.1", "::ffff:127.0.0.1"]) {
    assert.throws(() => selectPublicWorkflowAddress(["8.8.8.8", address]), /destination_not_public/);
  }
  for (const url of ["http://service.example.net/", "https://169.254.169.254/", "https://service.cluster.local/", "https://user@service.example.net/", "https://service.example.net:8443/", "https://service.example.net/?token=secret"]) {
    assert.throws(() => publicWorkflowEndpoint(url), /invalid_endpoint/);
  }
});
