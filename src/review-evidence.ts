import { z } from "zod";

export const reviewProfile = "review-v1";

const text = z.string().max(400).trim();
const reviewEvidence = z.strictObject({
  paymentEvidence: z.enum(["yes", "no", "unclear"]),
  paidFor: z.string().max(160).trim().refine((value) => !/^(?:unknown|unclear|none|n\/?a|null|unspecified)$/i.test(value),
    "Name the software or paid feature, or leave the field empty with an unconfirmed payment"),
  stance: z.enum(["problem", "benefit", "mixed", "neutral"]),
  problemKey: z.string().max(80).regex(/^(?:[a-z0-9]+(?:-[a-z0-9]+)*)?$/),
  problem: text,
  workaround: text,
  outcome: text,
  reason: text.min(1),
  evidenceQuote: text.min(1),
}).refine((review) => (review.paymentEvidence === "yes") === Boolean(review.paidFor), {
  path: ["paidFor"], message: "A paid product or feature is required only for confirmed payments",
});
export type ReviewEvidence = z.infer<typeof reviewEvidence>;

function normalizeWhitespace(value: string): string {
  return value.replace(/\s+/g, " ").trim();
}

export function parseReviewEvidence(value: unknown, sourceText: string): ReviewEvidence {
  const evidence = reviewEvidence.parse(value);
  if (!normalizeWhitespace(sourceText).includes(normalizeWhitespace(evidence.evidenceQuote))) {
    throw new Error("evidenceQuote must occur in the source text");
  }
  return evidence;
}

// Only the processing worker sets this profile and verifies the quote against the
// original source. Recheck the stored shape before exposing fields to consumers.
const successfulReview = z.object({
  profile: z.literal(reviewProfile),
  status: z.literal("succeeded"),
  output_format: z.literal("json"),
  output: reviewEvidence,
});

export function readReviewEvidence(customExtraction: unknown): ReviewEvidence | null {
  const stored = successfulReview.safeParse(customExtraction);
  return stored.success ? stored.data.output : null;
}
