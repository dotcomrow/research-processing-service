import { config } from "./config.js";

export type ResearchPolicyInput = {
  decisionPoint: "artifact-processing" | "discovery-frontier" | string;
  sourceType?: string;
  artifactType?: string;
  currentStatus?: string;
  contentLength?: number;
  depth?: number;
  attempts?: number;
  complaintCount?: number;
  featureRequestCount?: number;
  strengthCount?: number;
  conceptCount?: number;
  distinctSourceCount?: number;
  ratingCount?: number;
  confidence?: number;
  engagementScore?: number;
  rating?: number;
  price?: number;
  currentScore?: number;
  currentPriority?: number;
  aiAvailable?: boolean;
  embeddingAvailable?: boolean;
};

export type ProjectPolicyRule = {
  ruleKey: string;
  version: number;
  decisionPoint: string;
  minimumComplaints: number;
  minimumFeatureRequests: number;
  minimumStrengths: number;
  minimumDistinctSources: number;
  minimumRatingCount: number;
  maximumRating: number | null;
  minimumEngagementScore: number;
  sourceTypes: string[];
  baseScore: number;
  complaintWeight: number;
  featureRequestWeight: number;
  sourceWeight: number;
  strengthWeight: number;
  maximumScoreContribution: number;
  priority: number;
  revisitHours: number;
  minimumConfidence: number | null;
  useAiSummary: boolean | null;
  promoteImmediately: boolean;
  reason: string;
};

export type ResearchPolicyDecision = {
  decisionPoint: string;
  outcome: string;
  useAiSummary: boolean;
  createEmbedding: boolean;
  emitObservations: boolean;
  followLinks: boolean;
  promoteInvestigation: boolean;
  maxConcepts: number;
  maxSummaryCharacters: number;
  priority: number;
  revisitHours: number;
  opportunityScore: number;
  minimumConfidence: number;
  ruleVersion: string;
  reasons: string[];
};

export type ResearchPolicyEvaluation = {
  decision: ResearchPolicyDecision;
  provider: "drools" | "builtin";
  error?: string;
};

function number(value: unknown, fallback: number, minimum: number, maximum: number): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.max(minimum, Math.min(maximum, parsed)) : fallback;
}

function ruleMatches(rule: ProjectPolicyRule, input: ResearchPolicyInput): boolean {
  return rule.decisionPoint === input.decisionPoint
    && (input.complaintCount ?? 0) >= rule.minimumComplaints
    && (input.featureRequestCount ?? 0) >= rule.minimumFeatureRequests
    && (input.strengthCount ?? 0) >= rule.minimumStrengths
    && (input.distinctSourceCount ?? 0) >= rule.minimumDistinctSources
    && (input.ratingCount ?? 0) >= rule.minimumRatingCount
    && (rule.maximumRating === null || (input.rating ?? 0) <= rule.maximumRating)
    && (input.engagementScore ?? 0) >= rule.minimumEngagementScore
    && (rule.sourceTypes.length === 0 || rule.sourceTypes.includes(input.sourceType ?? ""));
}

function ruleContribution(rule: ProjectPolicyRule, input: ResearchPolicyInput): number {
  const value = rule.baseScore
    + (input.complaintCount ?? 0) * rule.complaintWeight
    + (input.featureRequestCount ?? 0) * rule.featureRequestWeight
    + (input.distinctSourceCount ?? 0) * rule.sourceWeight
    + (input.strengthCount ?? 0) * rule.strengthWeight;
  return Math.max(0, Math.min(rule.maximumScoreContribution, value));
}

function builtin(input: ResearchPolicyInput, reason: string, rules: ProjectPolicyRule[]): ResearchPolicyEvaluation {
  const complaints = input.complaintCount ?? 0;
  const requests = input.featureRequestCount ?? 0;
  const matchedRules = rules.filter((rule) => ruleMatches(rule, input));
  const score = number((input.currentScore ?? 0) + matchedRules.reduce((total, rule) => total + ruleContribution(rule, input), 0), 0, 0, 100);
  const lowSignal = input.decisionPoint === "artifact-processing" && complaints === 0 && requests === 0 && (input.conceptCount ?? 0) < 3;
  const repeatedFailure = input.decisionPoint === "discovery-frontier" && (input.attempts ?? 0) >= 5;
  const deep = input.decisionPoint === "discovery-frontier" && (input.depth ?? 0) >= 3;
  const forcePromotion = matchedRules.some((rule) => rule.promoteImmediately);
  const aiOverride = [...matchedRules].reverse().find((rule) => rule.useAiSummary !== null)?.useAiSummary;
  const confidenceOverride = matchedRules.reduce<number | null>((current, rule) => rule.minimumConfidence === null ? current : current === null ? rule.minimumConfidence : Math.min(current, rule.minimumConfidence), null);
  const configuredPriority = matchedRules.reduce((current, rule) => Math.max(current, rule.priority), number(input.currentPriority, 100, 0, 1000));
  const configuredRevisit = matchedRules.reduce((current, rule) => Math.min(current, rule.revisitHours), 168);
  return {
    provider: "builtin",
    decision: {
      decisionPoint: input.decisionPoint,
      outcome: repeatedFailure ? "REVIEW" : score >= 60 || forcePromotion ? "PROMOTE" : "PROCESS",
      useAiSummary: aiOverride ?? (Boolean(input.aiAvailable) && !lowSignal),
      createEmbedding: Boolean(input.embeddingAvailable) && !lowSignal,
      emitObservations: true,
      followLinks: !repeatedFailure && !deep,
      promoteInvestigation: score >= 60 || forcePromotion,
      maxConcepts: lowSignal ? 8 : 15,
      maxSummaryCharacters: 700,
      priority: repeatedFailure ? 25 : score >= 60 || forcePromotion ? Math.max(225, configuredPriority) : configuredPriority,
      revisitHours: repeatedFailure ? 168 : score >= 60 || forcePromotion ? Math.min(6, configuredRevisit) : lowSignal ? Math.max(336, configuredRevisit) : configuredRevisit,
      opportunityScore: score,
      minimumConfidence: confidenceOverride ?? 0.55,
      ruleVersion: `builtin-project-policy-${Math.max(0, ...matchedRules.map((rule) => rule.version))}`,
      reasons: [reason, ...matchedRules.map((rule) => rule.reason)]
    }
  };
}

function findDecision(value: unknown): Record<string, unknown> | null {
  if (Array.isArray(value)) {
    for (const item of value) { const found = findDecision(item); if (found) return found; }
    return null;
  }
  if (!value || typeof value !== "object") return null;
  const record = value as Record<string, unknown>;
  if (typeof record.outcome === "string" && typeof record.ruleVersion === "string") return record;
  for (const [key, item] of Object.entries(record)) {
    if (key.endsWith("ResearchPolicyDecision") && item && typeof item === "object") return item as Record<string, unknown>;
    const found = findDecision(item);
    if (found) return found;
  }
  return null;
}

function normalize(raw: Record<string, unknown>, input: ResearchPolicyInput): ResearchPolicyDecision {
  const reasons = Array.isArray(raw.reasons) ? raw.reasons.filter((value): value is string => typeof value === "string") : [];
  return {
    decisionPoint: typeof raw.decisionPoint === "string" ? raw.decisionPoint : input.decisionPoint,
    outcome: typeof raw.outcome === "string" ? raw.outcome : "PROCESS",
    useAiSummary: raw.useAiSummary === true,
    createEmbedding: raw.createEmbedding === true,
    emitObservations: raw.emitObservations !== false,
    followLinks: raw.followLinks !== false,
    promoteInvestigation: raw.promoteInvestigation === true,
    maxConcepts: Math.round(number(raw.maxConcepts, 15, 0, 100)),
    maxSummaryCharacters: Math.round(number(raw.maxSummaryCharacters, 700, 100, 10000)),
    priority: Math.round(number(raw.priority, 100, 0, 1000)),
    revisitHours: Math.round(number(raw.revisitHours, 168, 1, 8760)),
    opportunityScore: number(raw.opportunityScore, 0, 0, 100),
    minimumConfidence: number(raw.minimumConfidence, 0.55, 0, 1),
    ruleVersion: typeof raw.ruleVersion === "string" ? raw.ruleVersion : "research-policy",
    reasons
  };
}

export async function evaluateResearchPolicy(input: ResearchPolicyInput, rules: ProjectPolicyRule[] = []): Promise<ResearchPolicyEvaluation> {
  if (!config.RESEARCH_RULES_ENABLED) return builtin(input, "rules-disabled", rules);
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), config.RESEARCH_RULES_TIMEOUT_MS);
  try {
    const response = await fetch(`${config.RESEARCH_RULES_BASE_URL.replace(/\/$/, "")}/containers/instances/${encodeURIComponent(config.RESEARCH_RULES_CONTAINER_ID)}`, {
      method: "POST",
      headers: { "content-type": "application/json", accept: "application/json" },
      signal: controller.signal,
      body: JSON.stringify({
        lookup: config.RESEARCH_RULES_SESSION,
        commands: [
          { insert: { object: { "com.dotcomrow.rules.research.ResearchPolicyRequest": input }, "out-identifier": "request" } },
          ...rules.map((rule, index) => ({ insert: { object: { "com.dotcomrow.rules.research.ProjectPolicyRule": rule }, "out-identifier": `policy-rule-${index}` } })),
          { "fire-all-rules": {} },
          { "get-objects": { "out-identifier": "decisions", "object-filter": "com.dotcomrow.rules.research.ResearchPolicyDecision" } }
        ]
      })
    });
    if (!response.ok) throw new Error(`KIE research policy returned HTTP ${response.status}`);
    const payload: unknown = await response.json();
    const raw = findDecision(payload);
    if (!raw) throw new Error("KIE research policy returned no decision");
    return { provider: "drools", decision: normalize(raw, input) };
  } catch (error) {
    const message = error instanceof Error ? error.message : "KIE research policy request failed";
    console.warn("[research-policy] using built-in fallback", message);
    return { ...builtin(input, "rules-fallback", rules), error: message };
  } finally {
    clearTimeout(timeout);
  }
}
