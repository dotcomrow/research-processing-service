import { classifyFeedback, extractConcepts, type Classification } from "./analysis.js";
import type { ReviewEvidence } from "./review-evidence.js";

// Keep field names, payment labels and model explanations out of concept counts.
// The job key is also the primary entity used by the existing finding workflow.
export function reviewAnalysis(review: ReviewEvidence) {
  const content = [review.problem, review.workaround, review.outcome, review.evidenceQuote].filter(Boolean).join(" ");
  const concepts = extractConcepts(content, 50).filter((item) => item.key !== review.problemKey);
  if (review.problemKey) {
    concepts.unshift({ key: review.problemKey, display: review.problemKey.replaceAll("-", " "), count: 1 });
  }
  const classifications: Classification[] = [];
  if (review.stance === "problem" || review.stance === "mixed") classifications.push("complaint");
  if (review.stance === "benefit" || review.stance === "mixed") classifications.push("strength");
  if (review.workaround) classifications.push("workaround");
  if (classifyFeedback(content).includes("feature-request")) classifications.push("feature-request");
  if (!classifications.length) classifications.push("other");
  const summary = [
    review.problem, review.outcome, review.workaround && `Workaround: ${review.workaround}`,
    review.paidFor && `Reported software purchase: ${review.paidFor}`, `“${review.evidenceQuote}”`,
  ].filter(Boolean).join(" ");
  return { content, concepts, classifications, summary };
}
