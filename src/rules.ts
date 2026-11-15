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

function builtin(input: ResearchPolicyInput, reason: string): ResearchPolicyEvaluation {
  const complaints = input.complaintCount ?? 0;
  const requests = input.featureRequestCount ?? 0;
  const sources = input.distinctSourceCount ?? 0;
  const score = number((input.currentScore ?? 0) + complaints * 12 + requests * 15 + Math.min(20, sources * 4), 0, 0, 100);
  const lowSignal = input.decisionPoint === "artifact-processing" && complaints === 0 && requests === 0 && (input.conceptCount ?? 0) < 3;
  const repeatedFailure = input.decisionPoint === "discovery-frontier" && (input.attempts ?? 0) >= 5;
  const deep = input.decisionPoint === "discovery-frontier" && (input.depth ?? 0) >= 3;
  return {
    provider: "builtin",
    decision: {
      decisionPoint: input.decisionPoint,
      outcome: repeatedFailure ? "REVIEW" : score >= 60 ? "PROMOTE" : "PROCESS",
      useAiSummary: Boolean(input.aiAvailable) && !lowSignal,
      createEmbedding: Boolean(input.embeddingAvailable) && !lowSignal,
      emitObservations: true,
      followLinks: !repeatedFailure && !deep,
      promoteInvestigation: score >= 60,
      maxConcepts: lowSignal ? 8 : 15,
      maxSummaryCharacters: 700,
      priority: repeatedFailure ? 25 : score >= 60 ? 225 : number(input.currentPriority, 100, 0, 1000),
      revisitHours: repeatedFailure ? 168 : score >= 60 ? 6 : lowSignal ? 336 : 168,
      opportunityScore: score,
      minimumConfidence: 0.55,
      ruleVersion: "builtin-research-policy-1.0",
      reasons: [reason]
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

export async function evaluateResearchPolicy(input: ResearchPolicyInput): Promise<ResearchPolicyEvaluation> {
  if (!config.RESEARCH_RULES_ENABLED) return builtin(input, "rules-disabled");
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
    return { ...builtin(input, "rules-fallback"), error: message };
  } finally {
    clearTimeout(timeout);
  }
}
