import assert from "node:assert/strict";
import test from "node:test";
import { randomUUID } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import { answerContext, isDiscoveryQuestion, retrieveEvidence } from "../src/retrieval.js";
import { reviewAnalysis } from "../src/review-analysis.js";
import { parseReviewEvidence, type ReviewEvidence } from "../src/review-evidence.js";

const question = "Which recurring software problems are people paying to solve? Rank the three best opportunities for a solo developer with little time for support. Include specific evidence for and against each idea.";
const payment: ReviewEvidence = {
  paymentEvidence: "yes", paidFor: "Calendar Plus", stance: "problem", problemKey: "shared-calendar-sync",
  problem: "Calendar updates disappear", workaround: "Share a screenshot", outcome: "",
  reason: "The reviewer reports an actual purchase", evidenceQuote: "I bought Calendar Plus but changes disappear.",
};
const benefit: ReviewEvidence = { ...payment, paymentEvidence: "no", paidFor: "", stance: "benefit",
  problem: "", workaround: "", outcome: "Sharing works", reason: "No payment mentioned",
  evidenceQuote: "My family can see every change." };

test("broad research questions route to discovery and focused lookups retain keyword retrieval", () => {
  for (const q of [question, "What complaints do paying users have about software they purchased or subscribed to?",
    "What problems do people who paid for the app still have?", "paid paying subscription purchased bought license upgrade money",
    "What have customers paid for?", "What are reviewers paying for?"]) assert.equal(isDiscoveryQuestion(q), true);
  assert.equal(isDiscoveryQuestion("Which offline calendar problems are most common?"), false);
});

test("review analysis uses the job and stance without counting schema labels as themes", () => {
  const result = reviewAnalysis(benefit);
  assert.deepEqual(result.classifications, ["strength"]);
  assert.equal(result.concepts[0]?.key, "shared-calendar-sync");
  assert(!result.concepts.some(({ key }) => /payment|paid|evidence|problemkey|reason/.test(key)));
  assert.deepEqual(reviewAnalysis({ ...payment, stance: "mixed" }).classifications, ["complaint", "strength", "workaround"]);
});

test("discovery groups the scoped corpus before sampling, includes contrasting accounts and deduplicates copies", async (t) => {
  const db = new PGlite();
  t.after(() => db.close());
  await db.exec(`CREATE SCHEMA research;
    CREATE TABLE research.artifacts (id uuid, workspace_id uuid, project_id uuid, title text, canonical_url text,
      captured_at int, published_at int, content_sha256 text, source_metadata jsonb, deleted_at int);
    CREATE TABLE research.evidence_items (id uuid, artifact_id uuid, workspace_id uuid, project_id uuid,
      excerpt text, provenance jsonb, created_at int);`);
  const workspace = randomUUID(), project = randomUUID();
  let sequence = 0;
  const insert = async (review?: ReviewEvidence, options: { product?: string; provider?: string; reviewId?: string; digest?: string;
    space?: string; project?: string; deleted?: boolean; kind?: string; excerpt?: string; published?: number; queued?: boolean } = {}) => {
    const id = randomUUID(), space = options.space ?? workspace, scope = options.project ?? project;
    const provider = options.provider ?? "apple-app-store";
    const source = { provider, record_kind: options.kind ?? "review", app_name: "Calendar",
      ...(provider === "google-play" ? { package_id: options.product ?? "com.fixture.calendar" } : { track_id: options.product ?? "1" }), review_id: options.reviewId ?? id };
    await db.query("INSERT INTO research.artifacts VALUES ($1,$2,$3,'A title','https://example.org',$4,$5,$6,$7,$8)",
      [id, space, scope, ++sequence, options.published ?? 1, options.digest ?? id, JSON.stringify(source), options.deleted ? 1 : null]);
    if (options.queued) return id;
    const excerpt = options.excerpt ?? (review ? reviewAnalysis(review).summary : "A recent comment");
    const provenance = review ? { review_v1: parseReviewEvidence(review, review.evidenceQuote) } : {};
    await db.query("INSERT INTO research.evidence_items VALUES ($1,$1,$2,$3,$4,$5,$6)",
      [id, space, scope, excerpt, JSON.stringify(provenance), sequence]);
    return id;
  };
  const client = db as unknown as Parameters<typeof retrieveEvidence>[0];
  const find = (q: string) => retrieveEvidence(client, workspace, project, q);
  assert.deepEqual((await find(question)).rows, []);
  const queued = await insert(undefined, { queued: true });
  const pending = await find(question);
  assert.deepEqual(pending.rows, []);
  assert.deepEqual(pending.coverage, { total: 1, analyzed: 0, eligible: 0 });
  const pendingContext = answerContext(question, pending.rows, pending.discovery, pending.coverage);
  assert.equal(pendingContext.citations.length, 0);
  assert.match(pendingContext.prompt, /1 distinct non-listing records; 0 have validated review-v1 fields; 0 have usable evidence; 0 selected citations/);
  const buyer = await insert(payment, { reviewId: "a" });
  await insert(undefined, { reviewId: "a" }); // A second collection did not run the profile.
  await insert(undefined, { reviewId: "a", queued: true }); // A duplicate queued copy must not undo valid evidence.
  await insert(payment, { reviewId: "b", digest: "duplicate-body" });
  await insert(payment, { reviewId: "c", digest: "duplicate-body" });
  const happy = await insert(benefit, { product: "2" });
  await insert(payment, { reviewId: "edited" });
  await insert({ ...benefit, problemKey: "" }, { reviewId: "edited", published: 2 });
  await insert(payment, { space: randomUUID() });
  await insert(payment, { project: randomUUID() });
  await insert(payment, { deleted: true });
  await insert(payment, { kind: "listing" });
  for (let i = 0; i < 25; i++) await insert(undefined, { excerpt: "I would pay for better offline support." });

  const { rows, terms, coverage } = await find(question);
  assert.deepEqual(terms, []);
  assert.equal(rows.length, 12);
  assert.equal(rows[0]?.total, 30);
  assert.deepEqual(coverage, { total: 30, analyzed: 4, eligible: 29 });
  assert(!rows.some((row) => row.artifact_id === queued));
  assert.equal(rows[0]?.analyzed, 4);
  assert.equal(rows[0]?.purchases, 2);
  assert.equal(rows[0]?.benefits, 1);
  assert.equal(rows[0]?.reports, 3);
  assert.equal(rows[0]?.products, 2);
  assert(rows.some((row) => row.id === buyer));
  assert(rows.some((row) => row.id === happy));
  const context = answerContext(question, rows, true, coverage);
  assert.match(context.prompt, /30 distinct non-listing records; 4 have validated review-v1 fields; 29 have usable evidence; 12 selected citations/);
  assert(context.prompt.includes(payment.evidenceQuote));
  assert(context.prompt.includes(benefit.evidenceQuote));
  assert(context.prompt.includes("payment unknown"));
  assert.equal(context.citations[0]?.evidence_item_id, rows[0]?.id);
  assert.deepEqual((await find(question)).rows, rows);
  assert.equal((await find("What have customers paid for?")).rows[0]?.review?.paymentEvidence, "yes");
  const keyword = await find("offline");
  assert.equal(keyword.discovery, false);
  assert.equal(keyword.rows.length, 12);
  assert(keyword.rows.every((row) => row.excerpt.includes("offline")));
  assert.deepEqual((await find("rainforest")).rows, []);
  // Android review IDs are scoped by package and store. Repeated collection of
  // the same Android review is one report, but another package or store is distinct.
  const android = await insert(payment, {provider:"google-play", product:"com.fixture.calendar", reviewId:"a"});
  await insert(undefined, {provider:"google-play", product:"com.fixture.calendar", reviewId:"a", queued:true});
  await insert(benefit, {provider:"google-play", product:"com.fixture.other", reviewId:"a"});
  await insert(payment, {provider:"google-play", product:"com.fixture.calendar", reviewId:"listing", kind:"listing"});
  const crossStore = await find(question);
  assert.deepEqual(crossStore.coverage, {total:32, analyzed:6, eligible:31});
  assert.equal(crossStore.rows[0]?.reports, 5);
  assert.equal(crossStore.rows[0]?.products, 4);
  assert.equal(crossStore.rows[0]?.purchases, 3);
  assert(crossStore.rows.some(row => row.id === android));
  assert.match(answerContext(question, crossStore.rows, true, crossStore.coverage).prompt, /identified store apps 4/);

});

test("consumer limits hold for long questions and long evidence without losing citation ordinals", () => {
  const rows = Array.from({ length: 20 }, () => ({ id: randomUUID(), artifact_id: randomUUID(), title: "title".repeat(400),
    canonical_url: "https://example.org/" + "x".repeat(2000), score: 1, excerpt: "🌍".repeat(5000) }));
  const { citations, prompt } = answerContext("x".repeat(8000), rows, true);
  assert(prompt.length <= 33000);
  assert.equal(citations.length, 12);
  for (const [i, c] of citations.entries()) {
    assert.equal(c.ordinal, i + 1);
    assert.equal(c.canonical_url, null);
    assert(c.excerpt.length <= 2000 && !/[\uD800-\uDBFF]…$/.test(c.excerpt));
    assert(prompt.includes(`[${c.ordinal}] ${c.artifact_title}: ${c.excerpt}`));
  }
});
