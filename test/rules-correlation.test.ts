import assert from "node:assert/strict";
import test from "node:test";

process.env.DB_HOST = "localhost";
process.env.DB_USER = "test";
process.env.DB_PASSWORD = "test";
process.env.KAFKA_BROKERS = "localhost:9092";
process.env.RESEARCH_RULES_ENABLED = "true";

const { evaluateResearchPolicy } = await import("../src/rules.js");

const requestType = "com.dotcomrow.rules.research.ResearchPolicyRequest";
const decisionType = "com.dotcomrow.rules.research.ResearchPolicyDecision";
const input = { decisionPoint: "artifact-processing", conceptCount: 2 };

test("accepts only a single Drools decision tied to the current request", async (t) => {
  const requestIds = new Set<string>();
  const cases = [
    { name: "matching decision", accepted: true },
    { name: "different decision point", overrides: { decisionPoint: "discovery-frontier" } },
    { name: "previous request at the same decision point", usePreviousId: true },
    { name: "missing request ID", overrides: { requestId: undefined } },
    { name: "multiple decisions", duplicate: true },
    { name: "no decision", empty: true },
    { name: "KIE failure envelope", failure: true }
  ];

  for (const scenario of cases) {
    await t.test(scenario.name, async (context) => {
      context.mock.method(console, "warn", () => undefined);
      context.mock.method(globalThis, "fetch", async (_url: unknown, init: RequestInit) => {
        const request = JSON.parse(String(init.body)).commands[0].insert.object[requestType];
        const previousId = [...requestIds].at(-1);
        assert.equal(typeof request.requestId, "string");
        assert.ok(!requestIds.has(request.requestId));
        requestIds.add(request.requestId);

        const decision = {
          [decisionType]: {
            decisionPoint: request.decisionPoint,
            requestId: scenario.usePreviousId ? previousId : request.requestId,
            outcome: "PROMOTE",
            ruleVersion: "research-policy-test",
            ...scenario.overrides
          }
        };
        const decisions = scenario.empty ? [] : scenario.duplicate ? [decision, decision] : [decision];
        return Response.json({
          type: scenario.failure ? "FAILURE" : "SUCCESS",
          result: { "execution-results": { results: [{ key: "decisions", value: decisions }] } }
        });
      });

      const result = await evaluateResearchPolicy(input);
      assert.equal(result.decision.decisionPoint, input.decisionPoint);
      if (scenario.accepted) {
        assert.equal(result.provider, "drools");
        assert.equal(result.decision.outcome, "PROMOTE");
      } else {
        assert.equal(result.provider, "builtin");
        assert.equal(result.decision.outcome, "PROCESS");
        assert.ok(result.error?.startsWith("KIE research policy"));
      }
    });
  }
  assert.equal(requestIds.size, cases.length);
});
