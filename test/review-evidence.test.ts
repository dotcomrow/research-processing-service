import assert from "node:assert/strict";
import test from "node:test";
import { parseJsonExtraction } from "../src/extraction.js";
import { parseReviewEvidence, readReviewEvidence, type ReviewEvidence } from "../src/review-evidence.js";

const review: ReviewEvidence = {
  paymentEvidence: "yes",
  paidFor: "Team calendar",
  stance: "mixed",
  problemKey: "shared-calendar-sync",
  problem: "Sync lags.",
  workaround: "",
  outcome: "The team now sees all shifts.",
  reason: "The reviewer pays for shared shifts but sees sync delays.",
  evidenceQuote: "We pay for Team calendar to see all shifts, but sync lags.",
};
const source = "Update. We pay for Team\n calendar to see all shifts,\tbut sync lags. Please fix.";
const stored = { profile: "review-v1", status: "succeeded", output_format: "json", output: review };

test("review extraction accepts a source quote across whitespace and rejects changed wording or case", () => {
  const config = { profile: "review-v1" };
  assert.deepEqual(parseJsonExtraction(JSON.stringify(review), config, source), review);
  for (const evidenceQuote of ["We paid for Team calendar", "we pay for Team calendar", "We pay but sync lags."]) {
    assert.throws(() => parseJsonExtraction(JSON.stringify({ ...review, evidenceQuote }), config, source), /evidenceQuote/);
  }
});

test("review output requires all and only the specified fields, bounded strings, enums and a valid problem key", () => {
  for (const key of Object.keys(review)) {
    assert.throws(() => parseReviewEvidence({ ...review, [key]: undefined }, source), new RegExp(key));
  }
  for (const invalid of [
    { paymentEvidence: "maybe" }, { stance: "positive" }, { paidFor: "  " }, { paidFor: " Unclear " },
    { paymentEvidence: "no" }, { paymentEvidence: "unclear" },
    { problemKey: "Calendar sync" }, { problemKey: "a--b" }, { problemKey: "a".repeat(81) },
    { paidFor: "p".repeat(161) }, { outcome: "x".repeat(401) }, { reason: "  " },
    { evidenceQuote: "\n" }, { workaround: false }, { extra: "ignored?" },
  ]) {
    assert.throws(() => parseReviewEvidence({ ...review, ...invalid }, source));
  }
});

test("no and unclear payment evidence remain distinct without a paid feature or problem", () => {
  for (const paymentEvidence of ["no", "unclear"]) {
    const evidence = { ...review, paymentEvidence, paidFor: "", stance: "neutral", problemKey: "", problem: "",
      reason: "No firsthand payment described.", evidenceQuote: "The plan looks useful.", outcome: "" };
    assert.deepEqual(parseReviewEvidence(evidence, evidence.evidenceQuote), evidence);
  }
});

test("only a successful tagged JSON review is read as evidence", () => {
  assert.deepEqual(readReviewEvidence({ ...stored, chat_id: "abc" }), review);
  for (const value of [
    null, review, { ...stored, profile: undefined }, { ...stored, profile: "other" },
    { ...stored, status: "unavailable" }, { ...stored, status: "invalid-json" }, { ...stored, output_format: "text" },
    { ...stored, output: { ...review, reason: "" } }, { ...stored, output: { ...review, title: "spoof" } },
  ]) {
    assert.equal(readReviewEvidence(value), null);
  }
});

test("unmarked JSON extraction still follows the configured schema without review-specific validation", () => {
  const config = { json_schema: { type: "object", required: ["problem"] } };
  assert.deepEqual(parseJsonExtraction('{"problem":"export"}', config, ""), { problem: "export" });
  assert.throws(() => parseJsonExtraction("{}", config, ""), /output\.problem is required/);
});


test("attempted billing and enrollment are unknown, while completed payment remains supported", () => {
  for (const quote of ["They continue attempting to bill my card for almost $1,000.", "There is a subscription service they automatically sign you up for.", "They tried to charge me."]) {
    const bad = {...review,evidenceQuote:quote};
    const assessed = parseReviewEvidence(bad, quote);
    assert.equal(assessed.paymentEvidence,"unclear");
    assert.equal(assessed.paidFor,"");
    assert.equal(assessed.evidenceQuote,quote);
    assert.equal(assessed.stance,"mixed");
    assert.equal(readReviewEvidence({...stored,output:bad})?.paymentEvidence,"unclear");
  }
  const quote="I paid for Team calendar but they tried to charge me again.";
  assert.equal(parseReviewEvidence({...review,evidenceQuote:quote}, quote).paymentEvidence,"yes");
});
