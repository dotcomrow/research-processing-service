const stopwords = new Set("about after again also because been before being between could does from have into itself just more most other over same should some such than that their them then there these they this those through under very what when where which while will with would your http https www com org".split(" "));

export type Classification = "complaint" | "feature-request" | "strength" | "workaround" | "other";

export function deterministicSummary(text: string, maximum = 700): string {
  const normalized = text.replace(/\s+/g, " ").trim();
  if (normalized.length <= maximum) return normalized;
  const clipped = normalized.slice(0, maximum);
  const sentence = Math.max(clipped.lastIndexOf(". "), clipped.lastIndexOf("! "), clipped.lastIndexOf("? "));
  return `${clipped.slice(0, sentence > maximum / 2 ? sentence + 1 : maximum).trim()}…`;
}

export function extractConcepts(text: string, maximum = 15): Array<{ key: string; display: string; count: number }> {
  const counts = new Map<string, number>();
  for (const token of text.toLowerCase().match(/[a-z][a-z0-9-]{3,}/g) ?? []) {
    const normalized = token.replace(/^-+|-+$/g, "");
    if (!normalized || stopwords.has(normalized) || /^\d+$/.test(normalized)) continue;
    counts.set(normalized, (counts.get(normalized) ?? 0) + 1);
  }
  return [...counts.entries()].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])).slice(0, maximum)
    .map(([key, count]) => ({ key, display: key.replace(/-/g, " "), count }));
}

export function classifyFeedback(text: string): Classification[] {
  const value = text.toLowerCase();
  const classes = new Set<Classification>();
  if (/\b(broken|bugs?|crash(?:es|ed|ing)?|hate|awful|slow|problems?|issues?|frustrat(?:ed|ing|ion)?|doesn'?t work|cannot|can'?t)\b/.test(value)) classes.add("complaint");
  if (/\b(wish|please add|feature request|should have|needs? to|would like|if only|missing)\b/.test(value)) classes.add("feature-request");
  if (/\b(love|excellent|great|helpful|works well|best|reliable)\b/.test(value)) classes.add("strength");
  if (/\b(workaround|instead i|temporary fix|solved by|use .* instead)\b/.test(value)) classes.add("workaround");
  return classes.size > 0 ? [...classes] : ["other"];
}

export function questionTerms(question: string): string[] {
  return extractConcepts(question, 8).map((concept) => concept.key);
}
