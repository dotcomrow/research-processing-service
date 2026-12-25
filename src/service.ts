import { stageResultNotification, startSignalResultActions } from "./signal-result-actions.js";
import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { PoolClient } from "pg";
import { classifyFeedback, deterministicSummary, extractConcepts } from "./analysis.js";
import { config } from "./config.js";
import { processResearchMessage, withPeriodicHeartbeat } from "./consumer.js";
import { pool, withWorkspace } from "./db.js";
import { consumer, producer, publishEvent, type ResearchEvent } from "./kafka.js";
import { embed } from "./ollama.js";
import { generateForUser, purgeOpenWebUiWorkspace, transcribeForUser } from "./openwebui.js";
import { startPreviewCleanupServer } from "./preview-cleanup-server.js";
import { startSignalAnswerWorker } from "./signal-answer.js";
import { evaluateResearchPolicy, type ProjectPolicyRule } from "./rules.js";
import { parseJsonExtraction } from "./extraction.js";
import { readReviewEvidence, reviewProfile } from "./review-evidence.js";
import { reviewAnalysis } from "./review-analysis.js";
import { retrieveEvidence, answerContext } from "./retrieval.js";

let kafkaReady = false;
let kafkaFatal = false;
const closeSignalAnswerWorkers: Array<() => Promise<void>> = [];

function digest(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function numeric(value: unknown, fallback = 0): number {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function eventActor(event: ResearchEvent, fallback?: string | null): string {
  const actor = event.actor_principal_id ?? fallback;
  if (!actor) throw new Error("research event lacks actor_principal_id");
  return actor;
}

type EvidenceConvergence = {
  complaintCount: number;
  featureRequestCount: number;
  strengthCount: number;
  sourceConnectionIds: string[];
};

async function loadEvidenceConvergence(
  workspaceId: string,
  projectId: string,
  conceptKeys: string[]
): Promise<EvidenceConvergence> {
  if (conceptKeys.length === 0) {
    return { complaintCount: 0, featureRequestCount: 0, strengthCount: 0, sourceConnectionIds: [] };
  }
  return withWorkspace(workspaceId, async (client) => {
    const result = await client.query<{
      complaint_count: number;
      feature_request_count: number;
      strength_count: number;
      source_connection_ids: string[];
    }>(
      `WITH matched_entities AS (
         SELECT id FROM research.entities
         WHERE workspace_id = $1 AND entity_type = 'concept' AND entity_key = ANY($3::text[])
       )
       SELECT
         (SELECT count(*)::int FROM research.observations o
          WHERE o.project_id = $2 AND o.entity_id IN (SELECT id FROM matched_entities)
            AND o.observation_type = 'complaint') AS complaint_count,
         (SELECT count(*)::int FROM research.observations o
          WHERE o.project_id = $2 AND o.entity_id IN (SELECT id FROM matched_entities)
            AND o.observation_type = 'feature-request') AS feature_request_count,
         (SELECT count(*)::int FROM research.observations o
          WHERE o.project_id = $2 AND o.entity_id IN (SELECT id FROM matched_entities)
            AND o.observation_type = 'strength') AS strength_count,
         ARRAY(
           SELECT DISTINCT a.source_connection_id::text
           FROM research.entity_mentions em
           JOIN research.artifacts a ON a.id = em.artifact_id
           WHERE em.project_id = $2 AND em.entity_id IN (SELECT id FROM matched_entities)
         ) AS source_connection_ids`,
      [workspaceId, projectId, conceptKeys]
    );
    const row = result.rows[0];
    return {
      complaintCount: row?.complaint_count ?? 0,
      featureRequestCount: row?.feature_request_count ?? 0,
      strengthCount: row?.strength_count ?? 0,
      sourceConnectionIds: row?.source_connection_ids ?? []
    };
  });
}

async function loadProjectPolicyRules(workspaceId: string, projectId: string): Promise<ProjectPolicyRule[]> {
  return withWorkspace(workspaceId, async (client) => {
    const result = await client.query<{
      rule_key: string;
      version: number;
      decision_point: string;
      conditions: unknown;
      actions: unknown;
    }>(
      `SELECT rule_key, version, decision_point, conditions, actions
       FROM research.project_policy_rules
       WHERE project_id = $1 AND status = 'active'
       ORDER BY sort_order, rule_key`, [projectId]
    );
    return result.rows.map((row) => {
      const conditions = record(row.conditions);
      const actions = record(row.actions);
      const maximumRating = conditions.maximum_rating;
      const minimumConfidence = actions.minimum_confidence;
      const useAiSummary = actions.use_ai_summary;
      return {
        ruleKey: row.rule_key,
        version: Number(row.version),
        decisionPoint: row.decision_point,
        minimumComplaints: numeric(conditions.minimum_complaints),
        minimumFeatureRequests: numeric(conditions.minimum_feature_requests),
        minimumStrengths: numeric(conditions.minimum_strengths),
        minimumDistinctSources: numeric(conditions.minimum_distinct_sources),
        minimumRatingCount: numeric(conditions.minimum_rating_count),
        maximumRating: maximumRating === null || maximumRating === undefined ? null : numeric(maximumRating),
        minimumEngagementScore: numeric(conditions.minimum_engagement_score),
        sourceTypes: Array.isArray(conditions.source_types)
          ? conditions.source_types.filter((value): value is string => typeof value === "string")
          : [],
        baseScore: numeric(actions.base_score),
        complaintWeight: numeric(actions.complaint_weight),
        featureRequestWeight: numeric(actions.feature_request_weight),
        sourceWeight: numeric(actions.source_weight),
        strengthWeight: numeric(actions.strength_weight),
        maximumScoreContribution: numeric(actions.maximum_score_contribution, 100),
        priority: numeric(actions.priority, 100),
        revisitHours: numeric(actions.revisit_hours, 168),
        minimumConfidence: minimumConfidence === null || minimumConfidence === undefined ? null : numeric(minimumConfidence),
        useAiSummary: typeof useAiSummary === "boolean" ? useAiSummary : null,
        promoteImmediately: actions.promote_immediately === true,
        reason: typeof actions.reason === "string" ? actions.reason : row.rule_key
      };
    });
  });
}

async function recordAction(input: {
  workspaceId: string;
  projectId: string;
  actorPrincipalId: string;
  actionKey: string;
  resourceType: string;
  resourceId: string;
  correlationId: string;
  status: "requested" | "running" | "succeeded" | "partial" | "failed" | "cancelled";
  metadata?: Record<string, unknown>;
}): Promise<void> {
  await withWorkspace(input.workspaceId, (client) => client.query(
    `INSERT INTO research.action_audit
      (workspace_id, project_id, actor_principal_id, action_key, resource_type,
       resource_id, correlation_id, status, metadata)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
    [input.workspaceId, input.projectId, input.actorPrincipalId, input.actionKey,
     input.resourceType, input.resourceId, input.correlationId, input.status, input.metadata ?? {}]
  ));
}

async function ensurePipeline(client: PoolClient, workspaceId: string, projectId: string): Promise<string> {
  const existing = await client.query(
    `SELECT id FROM research.processing_pipelines
     WHERE workspace_id = $1 AND project_id = $2 AND pipeline_key = 'builtin-research-analysis' AND version = '1.0.0'`,
    [workspaceId, projectId]);
  if (existing.rows[0]) return existing.rows[0].id as string;
  const pipelineId = randomUUID();
  await client.query(
    `INSERT INTO research.processing_pipelines
      (id, workspace_id, project_id, domain_pack_key, domain_pack_version, pipeline_key, version, name, status)
     VALUES ($1, $2, $3, 'core', '1.0.0', 'builtin-research-analysis', '1.0.0', 'Built-in research analysis', 'active')`,
    [pipelineId, workspaceId, projectId]);
  const versions = await client.query(
    `SELECT pv.id, pd.processor_key
     FROM research.processor_versions pv JOIN research.processor_definitions pd ON pd.id = pv.processor_id
     WHERE pv.active AND pd.processor_key IN ('ai-summarizer','concept-extractor','feedback-classifier','embedding-generator')`);
  let step = 0;
  for (const version of versions.rows) {
    await client.query(
      `INSERT INTO research.pipeline_steps
        (pipeline_id, step_order, step_key, processor_version_id, output_key, required)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [pipelineId, step++, version.processor_key, version.id, version.processor_key, version.processor_key !== "embedding-generator"]);
  }
  return pipelineId;
}

async function updateConceptMetric(client: PoolClient, workspaceId: string, projectId: string, entityId: string): Promise<void> {
  await client.query(
    `INSERT INTO research.entity_metric_windows
      (workspace_id, project_id, entity_id, window_kind, window_start, window_end,
       artifact_count, mention_count, distinct_source_count, importance_score)
     SELECT $1, $2, $3, 'day', date_trunc('day', now()), date_trunc('day', now()) + interval '1 day',
       count(DISTINCT em.artifact_id), coalesce(sum(em.mention_count), 0),
       count(DISTINCT a.source_connection_id), coalesce(sum(em.mention_count), 0) * greatest(count(DISTINCT a.source_connection_id), 1)
     FROM research.entity_mentions em JOIN research.artifacts a ON a.id = em.artifact_id
     WHERE em.project_id = $2 AND em.entity_id = $3 AND em.created_at >= date_trunc('day', now())
     ON CONFLICT (project_id, entity_id, window_kind, window_start, window_end)
     DO UPDATE SET artifact_count = EXCLUDED.artifact_count, mention_count = EXCLUDED.mention_count,
       distinct_source_count = EXCLUDED.distinct_source_count, importance_score = EXCLUDED.importance_score,
       computed_at = now()`, [workspaceId, projectId, entityId]);
}

async function handlePolicyReevaluation(event: ResearchEvent): Promise<void> {
  const workspaceId = event.workspace_id;
  const projectId = event.project_id;
  const artifactId = event.payload.artifact_id;
  if (!workspaceId || !projectId || typeof artifactId !== "string") throw new Error("policy reevaluation lacks required identifiers");
  const actorPrincipalId = eventActor(event);
  const initial = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT a.id, a.title, a.artifact_type, a.source_connection_id, a.source_metadata,
              a.content_sha256, sc.source_type_key,
              analysis.summary_text, analysis.result AS analysis_result,
              evidence.id AS evidence_id,
              primary_entity.id AS entity_id, primary_entity.display_name AS entity_name
       FROM research.artifacts a
       JOIN research.source_connections sc ON sc.id = a.source_connection_id
       JOIN LATERAL (
         SELECT aa.summary_text, aa.result
         FROM research.artifact_analyses aa WHERE aa.artifact_id = a.id
         ORDER BY aa.created_at DESC LIMIT 1
       ) analysis ON true
       JOIN LATERAL (
         SELECT ei.id FROM research.evidence_items ei WHERE ei.artifact_id = a.id
         ORDER BY ei.created_at DESC LIMIT 1
       ) evidence ON true
       LEFT JOIN LATERAL (
         SELECT e.id, e.display_name
         FROM research.entity_mentions em JOIN research.entities e ON e.id = em.entity_id
         WHERE em.artifact_id = a.id ORDER BY em.created_at, e.id LIMIT 1
       ) primary_entity ON true
       WHERE a.id = $1 AND a.project_id = $2 AND a.deleted_at IS NULL`,
      [artifactId, projectId]
    );
    const artifact = result.rows[0] as {
      id: string; title: string | null; artifact_type: string; source_connection_id: string;
      source_metadata: unknown; content_sha256: string; source_type_key: string;
      summary_text: string | null; analysis_result: unknown; evidence_id: string;
      entity_id: string | null; entity_name: string | null;
    } | undefined;
    if (!artifact) throw new Error("analyzed artifact unavailable for policy reevaluation");
    const pipelineId = await ensurePipeline(client, workspaceId, projectId);
    const runId = randomUUID();
    const inserted = await client.query(
      `INSERT INTO research.processing_runs
        (id, workspace_id, project_id, artifact_id, pipeline_id, idempotency_key, status,
         started_at, input_sha256, correlation_id, initiated_by, metrics)
       VALUES ($1,$2,$3,$4,$5,$6,'running',now(),$7,$8,$9,$10)
       ON CONFLICT (artifact_id, pipeline_id, idempotency_key) DO NOTHING
       RETURNING id`,
      [runId, workspaceId, projectId, artifactId, pipelineId, event.idempotency_key,
       artifact.content_sha256, event.correlation_id, actorPrincipalId,
       { policy_only: true, reevaluation_batch_id: event.payload.reevaluation_batch_id ?? null, recollection: false }]
    );
    return inserted.rowCount === 1 ? { artifact, runId } : null;
  });
  if (!initial) return;

  const analysisResult = record(initial.artifact.analysis_result);
  const storedConcepts = Array.isArray(analysisResult.concepts)
    ? analysisResult.concepts.map(record).filter((concept) => typeof concept.key === "string")
    : [];
  const storedClassifications = Array.isArray(analysisResult.classifications)
    ? analysisResult.classifications.filter((value): value is string => typeof value === "string")
    : [];
  const convergence = await loadEvidenceConvergence(
    workspaceId, projectId, storedConcepts.slice(0, 10).map((concept) => String(concept.key))
  );
  const sourceConnectionIds = new Set(convergence.sourceConnectionIds);
  sourceConnectionIds.add(initial.artifact.source_connection_id);
  const metadata = record(initial.artifact.source_metadata);
  const projectPolicyRules = await loadProjectPolicyRules(workspaceId, projectId);
  const policyInput = {
    decisionPoint: "artifact-processing",
    sourceType: initial.artifact.source_type_key,
    artifactType: initial.artifact.artifact_type,
    contentLength: initial.artifact.summary_text?.length ?? 0,
    complaintCount: Math.max(convergence.complaintCount, storedClassifications.includes("complaint") ? 1 : 0),
    featureRequestCount: Math.max(convergence.featureRequestCount, storedClassifications.includes("feature-request") ? 1 : 0),
    strengthCount: Math.max(convergence.strengthCount, storedClassifications.includes("strength") ? 1 : 0),
    conceptCount: storedConcepts.length,
    distinctSourceCount: sourceConnectionIds.size,
    ratingCount: numeric(metadata.rating_count ?? metadata.ratingCount),
    rating: numeric(metadata.rating),
    price: numeric(metadata.price),
    engagementScore: numeric(metadata.engagement_score ?? metadata.points ?? metadata.score),
    confidence: 0.6,
    aiAvailable: false,
    embeddingAvailable: false
  };
  const policy = await evaluateResearchPolicy(policyInput, projectPolicyRules);

  await withWorkspace(workspaceId, async (client) => {
    await client.query(
      `INSERT INTO research.decisions
        (workspace_id, project_id, decision_type, status, rationale, decided_by, metadata)
       VALUES ($1,$2,'research-policy',$3,$4,$5,$6)`,
      [workspaceId, projectId, policy.decision.outcome.toLowerCase(), policy.decision.reasons.join(", "),
       policy.provider === "drools" ? "kie:research-policy" : "builtin:research-policy",
       { artifact_id: artifactId, processing_run_id: initial.runId, reevaluation: true,
         reevaluation_batch_id: event.payload.reevaluation_batch_id ?? null,
         input: policyInput, decision: policy.decision, provider: policy.provider, error: policy.error ?? null }]
    );
    const existingFinding = await client.query<{ id: string; status: string }>(
      `SELECT id, status FROM research.findings
       WHERE project_id = $1 AND finding_type = 'opportunity-candidate'
         AND (($3::uuid IS NOT NULL AND metrics->>'entity_id' = $3::text)
           OR ($3::uuid IS NULL AND metrics->>'artifact_id' = $2::text))
       LIMIT 1`, [projectId, artifactId, initial.artifact.entity_id]
    );
    const existing = existingFinding.rows[0];
    const findingMetrics = { artifact_id: artifactId, entity_id: initial.artifact.entity_id,
      source_type: initial.artifact.source_type_key, policy_provider: policy.provider,
      reasons: policy.decision.reasons, reevaluated_at: new Date().toISOString() };
    if (policy.decision.promoteInvestigation) {
      const findingId = existing?.id ?? randomUUID();
      const priority = policy.decision.opportunityScore >= 85 ? "urgent"
        : policy.decision.opportunityScore >= 70 ? "high" : "medium";
      const title = initial.artifact.entity_name
        ? `${initial.artifact.entity_name} opportunity`
        : initial.artifact.title ?? "Rule-promoted research opportunity";
      if (existing) {
        await client.query(
          `UPDATE research.findings SET title = $2, thesis = $3, status = 'candidate', priority = $4,
             current_score = $5, score_version = $6, metrics = metrics || $7::jsonb,
             last_seen_at = now(), updated_at = now() WHERE id = $1`,
          [findingId, title, initial.artifact.summary_text, priority, policy.decision.opportunityScore,
           policy.decision.ruleVersion, findingMetrics]
        );
      } else {
        await client.query(
          `INSERT INTO research.findings
            (id, workspace_id, project_id, finding_type, title, thesis, status,
             priority, current_score, score_version, evidence_count, metrics)
           VALUES ($1,$2,$3,'opportunity-candidate',$4,$5,'candidate',$6,$7,$8,1,$9)`,
          [findingId, workspaceId, projectId, title, initial.artifact.summary_text, priority,
           policy.decision.opportunityScore, policy.decision.ruleVersion, findingMetrics]
        );
      }
      await client.query(
        `INSERT INTO research.finding_evidence (finding_id, evidence_item_id, weight, rationale)
         VALUES ($1,$2,1,$3) ON CONFLICT DO NOTHING`,
        [findingId, initial.artifact.evidence_id, policy.decision.reasons.join(", ")]
      );
      await client.query(
        `UPDATE research.findings SET evidence_count = (
           SELECT count(*)::int FROM research.finding_evidence WHERE finding_id = $1
         ) WHERE id = $1`, [findingId]
      );
    } else if (existing && existing.status !== "promoted") {
      await client.query(
        `UPDATE research.findings SET status = 'archived', current_score = $2, score_version = $3,
           metrics = metrics || $4::jsonb, updated_at = now() WHERE id = $1`,
        [existing.id, policy.decision.opportunityScore, policy.decision.ruleVersion, findingMetrics]
      );
    }
    await client.query(
      `UPDATE research.processing_runs SET status = 'succeeded', finished_at = now(),
         output_sha256 = $2, metrics = metrics || $3::jsonb WHERE id = $1`,
      [initial.runId, digest(JSON.stringify(policy.decision)),
       { policy_only: true, policy_provider: policy.provider, policy_outcome: policy.decision.outcome,
         opportunity_score: policy.decision.opportunityScore, promote_investigation: policy.decision.promoteInvestigation }]
    );
  });
  await recordAction({ workspaceId, projectId, actorPrincipalId,
    actionKey: "project_policy.reevaluate_artifact", resourceType: "processing_run", resourceId: initial.runId,
    correlationId: event.correlation_id, status: "succeeded",
    metadata: { artifact_id: artifactId, reevaluation_batch_id: event.payload.reevaluation_batch_id ?? null,
      opportunity_score: policy.decision.opportunityScore, promoted: policy.decision.promoteInvestigation } });
}

async function handleArtifact(event: ResearchEvent): Promise<void> {
  if (event.event_type === "research.policy.reevaluation.requested") {
    await handlePolicyReevaluation(event);
    return;
  }
  const workspaceId = event.workspace_id;
  const projectId = event.project_id;
  const artifactId = event.payload.artifact_id;
  if (!workspaceId || !projectId || typeof artifactId !== "string") throw new Error("artifact event lacks required identifiers");

  const initial = await withWorkspace(workspaceId, async (client) => {
    const result = await client.query(
      `SELECT a.id, a.title, a.body_text, a.inline_payload, a.object_uri, a.content_sha256,
              a.source_connection_id,
              a.artifact_type, a.source_metadata, a.attributed_to, sc.source_type_key,
              coalesce(sq.query_definition, '{}'::jsonb) AS query_definition
       FROM research.artifacts a
       JOIN research.source_connections sc ON sc.id = a.source_connection_id
       LEFT JOIN research.collection_runs cr ON cr.id = a.collection_run_id
       LEFT JOIN research.collection_specs cs ON cs.id = cr.collection_spec_id
       LEFT JOIN research.search_queries sq ON sq.id = cs.search_query_id
       WHERE a.id = $1 AND a.project_id = $2`, [artifactId, projectId]);
    const artifact = result.rows[0] as { id: string; title: string | null; body_text: string | null; inline_payload: unknown; object_uri: string | null; content_sha256: string; source_connection_id: string; artifact_type: string; source_metadata: unknown; source_type_key: string; attributed_to: string | null; query_definition: unknown } | undefined;
    if (!artifact) throw new Error("artifact unavailable in workspace");
    const actorPrincipalId = eventActor(event, artifact.attributed_to);
    const principalResult = await client.query(
      "SELECT openwebui_user_id FROM research.principals WHERE principal_id = $1", [actorPrincipalId]);
    const openWebUiUserId = (principalResult.rows[0]?.openwebui_user_id as string | null | undefined) ?? null;
    const content = artifact.body_text ?? (artifact.inline_payload ? JSON.stringify(artifact.inline_payload) : null);
    if (!content) throw new Error(`artifact content is external at ${artifact.object_uri ?? "unknown location"}; durable object retrieval is not configured`);
    const pipelineId = await ensurePipeline(client, workspaceId, projectId);
    const runId = randomUUID();
    const inserted = await client.query(
      `INSERT INTO research.processing_runs
        (id, workspace_id, project_id, artifact_id, pipeline_id, idempotency_key, status, started_at, input_sha256, correlation_id, initiated_by)
       VALUES ($1, $2, $3, $4, $5, $6, 'running', now(), $7, $8, $9)
       ON CONFLICT (artifact_id, pipeline_id, idempotency_key) DO UPDATE
       SET status = 'running', started_at = now(), finished_at = NULL, error_summary = NULL
       WHERE processing_runs.status <> 'succeeded'
       RETURNING id`,
      [runId, workspaceId, projectId, artifactId, pipelineId, event.idempotency_key, artifact.content_sha256, event.correlation_id,
       actorPrincipalId]);
    const processingRunId = inserted.rows[0]?.id as string | undefined;
    return processingRunId ? { artifact, content, runId: processingRunId, actorPrincipalId, openWebUiUserId } : null;
  });
  if (!initial) return;
  await recordAction({ workspaceId, projectId, actorPrincipalId: initial.actorPrincipalId,
    actionKey: "artifact.process", resourceType: "processing_run", resourceId: initial.runId,
    correlationId: event.correlation_id, status: "running", metadata: { artifact_id: artifactId } });

  let sourceContent = initial.content;
  let transcription: { provider: string; text_length: number } | null = null;
  const sourceMetadata = record(initial.artifact.source_metadata);
  const queryDefinition = record(initial.artifact.query_definition);
  if (initial.artifact.source_type_key === "public-video" && sourceMetadata.transcript_pending === true) {
    const payload = record(initial.artifact.inline_payload);
    const mediaUrl = typeof payload.video_url === "string" ? payload.video_url : "";
    if (!mediaUrl) throw new Error("video artifact is missing its media URL");
    const transcribed = await transcribeForUser({
      openWebUiUserId: initial.openWebUiUserId,
      mediaUrl,
      language: typeof payload.language === "string" ? payload.language : null
    });
    if (!transcribed) throw new Error("OpenWebUI could not transcribe this media; verify the user has speech-to-text permission and the URL is a direct audio or video file");
    sourceContent = transcribed.text;
    transcription = { provider: "openwebui", text_length: sourceContent.length };
  }

  const extractionConfig = record(queryDefinition.ai_extraction);
  const extractionEnabled = extractionConfig.enabled === true;
  const analyzingReview = extractionEnabled && extractionConfig.profile === reviewProfile;
  let analysisContent = sourceContent;
  let customExtraction: Record<string, unknown> | null = null;
  let extractionChatId: string | null = null;
  if (analyzingReview && sourceMetadata.record_kind === "listing") {
    customExtraction = { status: "skipped-listing", output_format: "json" };
  } else if (extractionEnabled) {
    const extractionPrompt = typeof extractionConfig.prompt === "string" ? extractionConfig.prompt.trim() : "";
    if (!extractionPrompt) throw new Error("AI extraction is enabled but its prompt is empty");
    const outputFormat = extractionConfig.output_format === "json" ? "json" : "text";
    const schema = record(extractionConfig.json_schema);
    const formatInstruction = outputFormat === "json"
      ? `Return only valid JSON without Markdown fences.${Object.keys(schema).length > 0 ? ` The JSON must follow this schema: ${JSON.stringify(schema)}` : ""}`
      : "Return only the extracted text requested by the user.";
    const source = sourceContent.slice(0, 100000);
    const input = analyzingReview
      ? JSON.stringify({ app: sourceMetadata.app_name, title: initial.artifact.title, body: source })
      : source;
    const generated = await generateForUser({
      openWebUiUserId: initial.openWebUiUserId,
      title: `Task extraction: ${initial.artifact.title ?? artifactId}`,
      prompt: `${extractionPrompt}\n\n${formatInstruction}\n\nSOURCE CONTENT:\n${input}`,
      chatUserMessage: extractionPrompt,
      metadata: { workspace_id: workspaceId, project_id: projectId, artifact_id: artifactId, actor_principal_id: initial.actorPrincipalId, pipeline: "task-ai-extraction", output_format: outputFormat },
      tags: ["suncoast-research", "suncoast-research-extraction"],
      failureScope: "task-ai-extraction",
      timeoutMs: config.OLLAMA_TIMEOUT_MS,
      failureCooldownMs: config.OPENWEBUI_FAILURE_COOLDOWN_MS
    });
    if (generated) {
      extractionChatId = generated.chatId;
      if (outputFormat === "json") {
        try {
          const parsed = parseJsonExtraction(generated.text, extractionConfig, source);
          if (!analyzingReview) analysisContent = JSON.stringify(parsed);
          customExtraction = { status: "succeeded", output_format: outputFormat, output: parsed, chat_id: generated.chatId };
        } catch (error) {
          customExtraction = { status: "invalid-json", output_format: outputFormat, error: error instanceof Error ? error.message : "invalid JSON", raw_output: generated.text, chat_id: generated.chatId };
        }
      } else {
        analysisContent = generated.text;
        customExtraction = { status: "succeeded", output_format: outputFormat, output: generated.text, chat_id: generated.chatId };
      }
    } else customExtraction = { status: "unavailable", output_format: outputFormat };
  }

  if (analyzingReview && customExtraction) customExtraction.profile = reviewProfile;
  const review = readReviewEvidence(customExtraction);
  const analyzed = review && reviewAnalysis(review);
  if (analyzed) analysisContent = analyzed.content;
  const classifications = analyzed?.classifications ?? classifyFeedback(analysisContent);
  const preliminaryConcepts = analyzed?.concepts ?? extractConcepts(`${initial.artifact.title ?? ""} ${analysisContent}`, 50);
  const convergence = await loadEvidenceConvergence(
    workspaceId,
    projectId,
    preliminaryConcepts.slice(0, 10).map((concept) => concept.key)
  );
  const sourceConnectionIds = new Set(convergence.sourceConnectionIds);
  sourceConnectionIds.add(initial.artifact.source_connection_id);
  const projectPolicyRules = await loadProjectPolicyRules(workspaceId, projectId);
  const metadata = record(initial.artifact.source_metadata);
  const policyInput = {
    decisionPoint: "artifact-processing",
    sourceType: initial.artifact.source_type_key,
    artifactType: initial.artifact.artifact_type,
    contentLength: analysisContent.length,
    complaintCount: convergence.complaintCount + (classifications.includes("complaint") ? 1 : 0),
    featureRequestCount: convergence.featureRequestCount + (classifications.includes("feature-request") ? 1 : 0),
    strengthCount: convergence.strengthCount + (classifications.includes("strength") ? 1 : 0),
    conceptCount: preliminaryConcepts.length,
    distinctSourceCount: sourceConnectionIds.size,
    ratingCount: numeric(metadata.rating_count ?? metadata.ratingCount),
    rating: numeric(metadata.rating),
    price: numeric(metadata.price),
    engagementScore: numeric(metadata.engagement_score ?? metadata.points ?? metadata.score),
    confidence: config.OPENWEBUI_ENABLED && initial.openWebUiUserId ? 0.8 : 0.6,
    aiAvailable: config.OPENWEBUI_ENABLED && Boolean(initial.openWebUiUserId),
    embeddingAvailable: config.OLLAMA_EMBEDDING_ENABLED
  };
  const policy = await evaluateResearchPolicy(policyInput, projectPolicyRules);
  const fallbackSummary = deterministicSummary(analyzed?.summary ?? analysisContent, policy.decision.maxSummaryCharacters);
  const generatedSummaryResult = !analyzingReview && policy.decision.useAiSummary
    ? await generateForUser({
      openWebUiUserId: initial.openWebUiUserId,
      title: `Research summary: ${initial.artifact.title ?? artifactId}`,
      prompt: `Summarize this source as factual research evidence. Do not invent claims. Keep important complaints, requests, strengths, and numbers.\n\n${analysisContent.slice(0, 24000)}`,
      metadata: { workspace_id: workspaceId, project_id: projectId, artifact_id: artifactId, actor_principal_id: initial.actorPrincipalId },
      failureScope: "artifact-summary",
      timeoutMs: config.OPENWEBUI_ARTIFACT_TIMEOUT_MS,
      failureCooldownMs: config.OPENWEBUI_FAILURE_COOLDOWN_MS
    })
    : null;
  const generatedSummary = generatedSummaryResult?.text ?? null;
  const summary = generatedSummary ?? fallbackSummary;
  const concepts = preliminaryConcepts.slice(0, policy.decision.maxConcepts);
  const evidenceConfidence = generatedSummary || review ? 0.8 : 0.6;
  const summaryModel = generatedSummary || review ? config.OLLAMA_MODEL : "deterministic";
  const emittedClassifications = policy.decision.emitObservations && evidenceConfidence >= policy.decision.minimumConfidence ? classifications : [];
  const vector = policy.decision.createEmbedding ? await embed(summary) : null;

  await withWorkspace(workspaceId, async (client) => {
    const evidenceResult = await client.query(
      `INSERT INTO research.evidence_items
        (workspace_id, project_id, artifact_id, evidence_type, excerpt, confidence, provenance)
       VALUES ($1, $2, $3, 'summary', $4, $5, $6) RETURNING id`,
      [workspaceId, projectId, artifactId, summary, evidenceConfidence,
       { processing_run_id: initial.runId, model: summaryModel,
         ...(review ? { review_v1: review } : {}), policy_provider: policy.provider, rule_version: policy.decision.ruleVersion }]);
    const evidenceId = evidenceResult.rows[0].id as string;
    const entityIds: string[] = [];
    for (const concept of concepts) {
      const entityResult = await client.query(
        `INSERT INTO research.entities
          (workspace_id, entity_type, entity_key, display_name)
         VALUES ($1, 'concept', $2, $3)
         ON CONFLICT (workspace_id, entity_type, entity_key)
         DO UPDATE SET display_name = EXCLUDED.display_name, last_seen_at = now(), updated_at = now()
         RETURNING id`, [workspaceId, concept.key, concept.display]);
      const entityId = entityResult.rows[0].id as string;
      entityIds.push(entityId);
      await client.query(
        `INSERT INTO research.entity_mentions
          (workspace_id, project_id, artifact_id, evidence_item_id, entity_id, processing_run_id,
           mention_role, mention_count, relevance, confidence, context_excerpt, extraction_metadata)
         VALUES ($1, $2, $3, $4, $5, $6, 'topic', $7, $8, $9, $10, $11)`,
        [workspaceId, projectId, artifactId, evidenceId, entityId, initial.runId, concept.count,
         Math.min(1, concept.count / 10), evidenceConfidence, summary.slice(0, 1000), { extractor: "builtin-concepts", version: "1.0.0", policy_rule_version: policy.decision.ruleVersion }]);
    }
    for (const classification of emittedClassifications) {
      const observation = await client.query(
        `INSERT INTO research.observations
          (workspace_id, project_id, entity_id, observation_type, label, polarity, value_text,
           confidence, evidence_count, model_ref)
         VALUES ($1, $2, $3, $4, $4, $5, $6, $7, 1, $8) RETURNING id`,
        [workspaceId, projectId, entityIds[0] ?? null, classification,
         classification === "strength" ? "positive" : classification === "other" ? "neutral" : "negative",
         summary, evidenceConfidence, generatedSummary || review ? config.OLLAMA_MODEL : "builtin-feedback-v1"]);
      await client.query("INSERT INTO research.observation_evidence (observation_id, evidence_item_id) VALUES ($1, $2)",
        [observation.rows[0].id, evidenceId]);
    }
    await client.query(
      `INSERT INTO research.decisions
        (workspace_id, project_id, decision_type, status, rationale, decided_by, metadata)
       VALUES ($1,$2,'research-policy',$3,$4,$5,$6)`,
      [workspaceId, projectId, policy.decision.outcome.toLowerCase(), policy.decision.reasons.join(", "),
       policy.provider === "drools" ? "kie:research-policy" : "builtin:research-policy",
       { artifact_id: artifactId, processing_run_id: initial.runId, input: policyInput,
         decision: policy.decision, provider: policy.provider, error: policy.error ?? null }]);
    if (policy.decision.opportunityScore > 0) {
      await client.query(
        `INSERT INTO research.signals
          (workspace_id, project_id, entity_id, signal_type, direction, value,
           normalized_value, confidence, inputs, model_ref)
         VALUES ($1,$2,$3,'rule-opportunity-score',$4,$5,$6,$7,$8,$9)`,
        [workspaceId, projectId, entityIds[0] ?? null,
         policy.decision.opportunityScore >= 60 ? "up" : "flat",
         policy.decision.opportunityScore, policy.decision.opportunityScore / 100,
         evidenceConfidence, { artifact_id: artifactId, reasons: policy.decision.reasons },
         policy.decision.ruleVersion]);
    }
    if (policy.decision.promoteInvestigation) {
      const primaryEntityId = entityIds[0] ?? null;
      const primaryConcept = concepts[0]?.display ?? null;
      const existingFinding = await client.query(
        `SELECT f.id FROM research.findings f
         WHERE f.project_id = $1 AND f.finding_type = 'opportunity-candidate'
           AND (($3::uuid IS NOT NULL AND f.metrics->>'entity_id' = $3::text)
             OR ($3::uuid IS NULL AND f.metrics->>'artifact_id' = $2::text))
         LIMIT 1`, [projectId, artifactId, primaryEntityId]);
      const priority = policy.decision.opportunityScore >= 85 ? "urgent"
        : policy.decision.opportunityScore >= 70 ? "high" : "medium";
      const findingId = (existingFinding.rows[0]?.id as string | undefined) ?? randomUUID();
      const findingTitle = primaryConcept ? `${primaryConcept} opportunity` : initial.artifact.title ?? "Rule-promoted research opportunity";
      const findingMetrics = { artifact_id: artifactId, entity_id: primaryEntityId,
        source_type: initial.artifact.source_type_key,
        policy_provider: policy.provider, reasons: policy.decision.reasons };
      if (existingFinding.rowCount === 1) {
        await client.query(
          `UPDATE research.findings SET title = $2, thesis = $3, priority = $4,
             current_score = GREATEST(COALESCE(current_score, 0), $5), score_version = $6,
             metrics = metrics || $7::jsonb, last_seen_at = now(), updated_at = now() WHERE id = $1`,
          [findingId, findingTitle, summary, priority, policy.decision.opportunityScore,
           policy.decision.ruleVersion, findingMetrics]);
      } else {
        await client.query(
          `INSERT INTO research.findings
            (id, workspace_id, project_id, finding_type, title, thesis, status,
             priority, current_score, score_version, evidence_count, metrics)
           VALUES ($1,$2,$3,'opportunity-candidate',$4,$5,'candidate',$6,$7,$8,1,$9)`,
          [findingId, workspaceId, projectId,
           findingTitle, summary,
           priority, policy.decision.opportunityScore, policy.decision.ruleVersion,
           findingMetrics]);
      }
      await client.query(
        `INSERT INTO research.finding_evidence (finding_id, evidence_item_id, weight, rationale)
         VALUES ($1,$2,1,$3) ON CONFLICT DO NOTHING`,
        [findingId, evidenceId, policy.decision.reasons.join(", ")]);
      await client.query(
        `UPDATE research.findings SET evidence_count = (
           SELECT count(*)::int FROM research.finding_evidence WHERE finding_id = $1
         ) WHERE id = $1`, [findingId]);
    }
    if (vector) {
      await client.query(
        `INSERT INTO research.embeddings
          (workspace_id, project_id, subject_type, subject_id, model_key, model_version, dimensions, embedding_values, content_sha256)
         VALUES ($1, $2, 'artifact-summary', $3, $4, 'latest', $5, $6, $7)
         ON CONFLICT DO NOTHING`,
        [workspaceId, projectId, artifactId, config.OLLAMA_EMBEDDING_MODEL, vector.length, vector, digest(summary)]);
    }
    const analysis = await client.query<{ id: string }>(
      `INSERT INTO research.artifact_analyses
        (workspace_id, project_id, artifact_id, processing_run_id, analysis_type, analysis_version,
         summary_text, result, confidence, model_ref, content_sha256, openwebui_chat_id)
       VALUES ($1, $2, $3, $4, 'research-analysis', '1.0.0', $5, $6, $7, $8, $9, $10) RETURNING id`,
      [workspaceId, projectId, artifactId, initial.runId, summary,
       { concepts, classifications: emittedClassifications, policy: policy.decision, policy_provider: policy.provider,
         transcription, custom_extraction: customExtraction },
       evidenceConfidence, generatedSummary || customExtraction?.status === "succeeded" ? config.OLLAMA_MODEL : "deterministic", digest(summary), generatedSummaryResult?.chatId ?? extractionChatId]);
    const resultId = analysis.rows[0]?.id;
    if (resultId && process.env.SIGNAL_RESULT_ACTIONS_ENABLED === "true") {
      await stageResultNotification(client, { workspaceId, projectId }, resultId);
    }
    for (const entityId of entityIds) await updateConceptMetric(client, workspaceId, projectId, entityId);
    await client.query(
      `UPDATE research.processing_runs SET status = 'succeeded', finished_at = now(), output_sha256 = $2,
       metrics = $3 WHERE id = $1`, [initial.runId, digest(JSON.stringify({ summary, concepts, classifications: emittedClassifications, policy: policy.decision })),
       { concept_count: concepts.length, classifications: emittedClassifications, embedding_dimensions: vector?.length ?? 0,
         transcription_provider: transcription?.provider ?? null, ai_extraction_status: customExtraction?.status ?? null,
         ai_extraction_chat_id: extractionChatId,
         policy_provider: policy.provider, policy_outcome: policy.decision.outcome,
         opportunity_score: policy.decision.opportunityScore, promote_investigation: policy.decision.promoteInvestigation }]);
  });

  await recordAction({ workspaceId, projectId, actorPrincipalId: initial.actorPrincipalId,
    actionKey: "artifact.process", resourceType: "processing_run", resourceId: initial.runId,
    correlationId: event.correlation_id, status: "succeeded",
    metadata: { artifact_id: artifactId, model_ref: summaryModel } });

  await publishEvent({
    topic: "research.processing.events.v1", eventType: "research.processing.succeeded",
    workspaceId, projectId, actorPrincipalId: initial.actorPrincipalId,
    correlationId: event.correlation_id, causationId: event.event_id,
    idempotencyKey: `processing:${initial.runId}`, payload: { processing_run_id: initial.runId, artifact_id: artifactId, concept_count: concepts.length }
  });
}

async function handleQuestion(event: ResearchEvent): Promise<void> {
  const workspaceId = event.workspace_id;
  const projectId = event.project_id;
  const questionId = event.payload.question_id;
  if (!workspaceId || !projectId || typeof questionId !== "string") throw new Error("question event lacks required identifiers");
  const retrieved = await withWorkspace(workspaceId, async (client) => {
    const questionResult = await client.query(
      `SELECT question_text, asked_by, openwebui_user_id
       FROM research.research_questions WHERE id = $1 AND project_id = $2`, [questionId, projectId]);
    if (!questionResult.rows[0]) throw new Error("question unavailable in workspace");
    const question = questionResult.rows[0].question_text as string;
    const actorPrincipalId = eventActor(event, questionResult.rows[0].asked_by as string | null);
    const openWebUiUserId = (questionResult.rows[0].openwebui_user_id as string | null | undefined) ?? null;
    await client.query("UPDATE research.research_questions SET status = 'retrieving' WHERE id = $1", [questionId]);
    const retrievalId = randomUUID();
    const evidence = await retrieveEvidence(client, workspaceId, projectId, question);
    await client.query(
      `INSERT INTO research.retrieval_runs
        (id, question_id, retrieval_method, query_terms, status, started_at, requested_by)
       VALUES ($1, $2, $3, $4::jsonb, 'running', now(), $5)`,
      [retrievalId, questionId, evidence.discovery ? "hybrid" : "keyword", JSON.stringify(evidence.terms), actorPrincipalId]);
    let rank = 1;
    for (const item of evidence.rows) {
      await client.query(
        `INSERT INTO research.retrieval_results
          (retrieval_run_id, rank, subject_type, subject_id, artifact_id, evidence_item_id, keyword_score, combined_score)
         VALUES ($1, $2, 'evidence', $3, $4, $3, $5, $5)`,
        [retrievalId, rank++, item.id, item.artifact_id, Number(item.score)]);
    }
    await client.query("UPDATE research.retrieval_runs SET status = 'succeeded', finished_at = now(), metrics = $2 WHERE id = $1",
      [retrievalId, { result_count: evidence.rows.length, strategy: evidence.discovery ? "review-v1" : "keyword", coverage: evidence.coverage }]);
    await client.query("UPDATE research.research_questions SET status = 'answering' WHERE id = $1", [questionId]);
    return { question, retrievalId, actorPrincipalId, openWebUiUserId,
      evidence: evidence.rows, discovery: evidence.discovery, coverage: evidence.coverage };
  });

  await recordAction({ workspaceId, projectId, actorPrincipalId: retrieved.actorPrincipalId,
    actionKey: "research_question.answer", resourceType: "research_question", resourceId: questionId,
    correlationId: event.correlation_id, status: "running" });

  const { prompt, citations: openWebUiCitations } = answerContext(retrieved.question, retrieved.evidence, retrieved.discovery, retrieved.coverage);
  const answerConfidence = retrieved.evidence.length > 0 ? 0.8 : 0.2;
  const generatedResult = await generateForUser({
    openWebUiUserId: retrieved.openWebUiUserId,
    title: `Research answer: ${retrieved.question}`,
    prompt,
    chatUserMessage: retrieved.question,
    metadata: {
      kind: "research-answer",
      workspace_id: workspaceId,
      project_id: projectId,
      question_id: questionId,
      question_text: retrieved.question,
      actor_principal_id: retrieved.actorPrincipalId,
      model_ref: config.OLLAMA_MODEL,
      confidence: answerConfidence,
      citations: openWebUiCitations
    },
    tags: ["suncoast-research", "suncoast-research-answer", `suncoast-project-${projectId}`, `suncoast-question-${questionId}`]
  });
  const generated = generatedResult?.text ?? null;
  const fallback = retrieved.evidence.length > 0
    ? `The available evidence indicates:\n\n${openWebUiCitations.slice(0, 5).map((item, index) => `- ${deterministicSummary(item.excerpt, retrieved.discovery ? 900 : 300)} [${index + 1}]`).join("\n")}`
    : "There is not enough collected evidence to answer this question yet.";
  const answer = generated ?? fallback;

  const answerId = await withWorkspace(workspaceId, async (client) => {
    const id = randomUUID();
    await client.query(
      `INSERT INTO research.generated_answers
        (id, question_id, retrieval_run_id, answer_version, answer_text, model_ref, confidence, status,
         generated_for, openwebui_chat_id)
       VALUES ($1, $2, $3, 1, $4, $5, $6, 'ready', $7, $8)
       ON CONFLICT (question_id, answer_version) DO UPDATE SET answer_text = EXCLUDED.answer_text,
         model_ref = EXCLUDED.model_ref, confidence = EXCLUDED.confidence, status = 'ready',
         generated_for = EXCLUDED.generated_for, openwebui_chat_id = EXCLUDED.openwebui_chat_id`,
      [id, questionId, retrieved.retrievalId, answer, generated ? config.OLLAMA_MODEL : "deterministic-evidence-v1",
       retrieved.evidence.length > 0 ? (generated ? answerConfidence : 0.6) : answerConfidence,
       retrieved.actorPrincipalId, generatedResult?.chatId ?? null]);
    const answerResult = await client.query("SELECT id FROM research.generated_answers WHERE question_id = $1 AND answer_version = 1", [questionId]);
    const actualId = answerResult.rows[0].id as string;
    for (const [index, item] of retrieved.evidence.entries()) {
      await client.query(
        `INSERT INTO research.answer_citations (answer_id, evidence_item_id, ordinal)
         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
        [actualId, item.id, index + 1]);
    }
    await client.query(
      "UPDATE research.research_questions SET status = 'answered', answered_at = now(), openwebui_chat_id = $2 WHERE id = $1",
      [questionId, generatedResult?.chatId ?? null]);
    return actualId;
  });
  await recordAction({ workspaceId, projectId, actorPrincipalId: retrieved.actorPrincipalId,
    actionKey: "research_question.answer", resourceType: "generated_answer", resourceId: answerId,
    correlationId: event.correlation_id, status: "succeeded",
    metadata: { question_id: questionId, model_ref: generated ? config.OLLAMA_MODEL : "deterministic-evidence-v1",
      openwebui_chat_id: generatedResult?.chatId ?? null } });
  await publishEvent({
    topic: "research.answer.generated.v1", eventType: "research.answer.generated",
    workspaceId, projectId, actorPrincipalId: retrieved.actorPrincipalId,
    correlationId: event.correlation_id, causationId: event.event_id,
    idempotencyKey: `answer:${answerId}`, payload: { question_id: questionId, answer_id: answerId, citation_count: retrieved.evidence.length }
  });
}

async function recordFailure(event: ResearchEvent, topic: string, error: unknown): Promise<void> {
  if (!event.workspace_id || !event.project_id) return;
  const message = error instanceof Error ? error.message : "processing failed";
  await withWorkspace(event.workspace_id, async (client) => {
    let actorPrincipalId = event.actor_principal_id ?? null;
    if (!actorPrincipalId && typeof event.payload.artifact_id === "string") {
      const result = await client.query("SELECT attributed_to FROM research.artifacts WHERE id = $1", [event.payload.artifact_id]);
      actorPrincipalId = (result.rows[0]?.attributed_to as string | null | undefined) ?? null;
    }
    if (!actorPrincipalId && typeof event.payload.question_id === "string") {
      const result = await client.query("SELECT asked_by FROM research.research_questions WHERE id = $1", [event.payload.question_id]);
      actorPrincipalId = (result.rows[0]?.asked_by as string | null | undefined) ?? null;
    }
    await client.query(
      `INSERT INTO research.processing_failures
        (workspace_id, project_id, stage, source_reference, correlation_id, error_class,
         error_message, retryable, payload)
       VALUES ($1, $2, $3, $4, $5, $6, $7, true, $8)`,
      [event.workspace_id, event.project_id, topic,
       String(event.payload.artifact_id ?? event.payload.question_id ?? event.event_id),
       event.correlation_id, error instanceof Error ? error.name : "Error", message.slice(0, 4000), event.payload]);
    if (typeof event.payload.artifact_id === "string") {
      await client.query(
        `UPDATE research.processing_runs SET status = 'failed', finished_at = now(), error_summary = $3
         WHERE artifact_id = $1 AND idempotency_key = $2 AND status IN ('queued','running')`,
        [event.payload.artifact_id, event.idempotency_key, message.slice(0, 4000)]);
    }
    if (typeof event.payload.question_id === "string") {
      await client.query("UPDATE research.research_questions SET status = 'failed' WHERE id = $1",
        [event.payload.question_id]);
    }
    if (actorPrincipalId) {
      await client.query(
        `INSERT INTO research.action_audit
          (workspace_id, project_id, actor_principal_id, action_key, resource_type,
           resource_id, correlation_id, status, metadata)
         VALUES ($1,$2,$3,$4,$5,$6,$7,'failed',$8)`,
        [event.workspace_id, event.project_id, actorPrincipalId,
         typeof event.payload.question_id === "string" ? "research_question.answer" : "artifact.process",
         typeof event.payload.question_id === "string" ? "research_question" : "artifact",
         String(event.payload.question_id ?? event.payload.artifact_id ?? event.event_id),
         event.correlation_id, { stage: topic, error: message.slice(0, 1000) }]
      );
    }
  });
}

const healthServer = createServer(async (req, res) => {
  if (req.url === "/healthz") {
    const status = kafkaFatal ? 500 : 200;
    return void res.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify({ ok: !kafkaFatal }));
  }
  if (req.url === "/readyz") {
    try {
      await pool.query("SELECT 1");
      return void res.writeHead(kafkaReady ? 200 : 503, { "content-type": "application/json" }).end(JSON.stringify({ ok: kafkaReady }));
    } catch { return void res.writeHead(503).end(); }
  }
  res.writeHead(404).end();
}).listen(config.PORT);

const cleanupServer = startPreviewCleanupServer(async (workspaceId, principal) => {
  const { rows } = await withWorkspace(workspaceId, (client) => client.query<{ openwebui_user_id: string }>(
    `SELECT openwebui_user_id FROM research.principals
     WHERE principal_id = $2 AND openwebui_user_id IS NOT NULL
     UNION
     SELECT openwebui_user_id FROM research.research_questions
     WHERE workspace_id = $1 AND asked_by = $2 AND openwebui_user_id IS NOT NULL`,
    [workspaceId, principal],
  ));
  await purgeOpenWebUiWorkspace(workspaceId, rows.map((row) => row.openwebui_user_id));
});

async function main(): Promise<void> {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topics: ["research.artifact.ingested.v1", "research.question.commands.v1"], fromBeginning: false });
  consumer.on(consumer.events.GROUP_JOIN, () => {
    kafkaReady = true;
    kafkaFatal = false;
  });
  consumer.on(consumer.events.STOP, () => { kafkaReady = false; });
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    kafkaReady = false;
    kafkaFatal = !payload.restart;
    console.error("[research-processing-service] Kafka consumer crashed", payload.error);
  });
  await consumer.run({ eachMessage: async ({ topic, message, heartbeat }) => {
    await withPeriodicHeartbeat(
      () => processResearchMessage(
        message.value,
        (event) => topic === "research.artifact.ingested.v1" ? handleArtifact(event) : handleQuestion(event),
        (event, error) => recordFailure(event, topic, error)
      ),
      heartbeat
    );
  }});
}
if (process.env.SIGNAL_ANSWER_ENABLED === "true") {
  for (const channel of ["preview", "production"] as const) {
    void startSignalAnswerWorker(channel).then((close) => { closeSignalAnswerWorkers.push(close); }).catch(() => {
      console.error("[research-processing-service] Signal answer worker startup failed", channel);
    });
  }
}
if (process.env.SIGNAL_RESULT_ACTIONS_ENABLED === "true") {
  for (const channel of ["preview", "production"] as const) {
    void startSignalResultActions(channel).then((close) => { closeSignalAnswerWorkers.push(close); }).catch(() => {
      console.error("[research-processing-service] Signal Result actions worker startup failed", channel);
    });
  }
}
void main().catch((error) => { console.error("[research-processing-service] fatal", error); process.exitCode = 1; });

async function shutdown(): Promise<void> {
  cleanupServer.close();
  healthServer.close();
  await Promise.allSettled([consumer.disconnect(), producer.disconnect(), ...closeSignalAnswerWorkers.map((close) => close()), pool.end()]);
}
process.on("SIGTERM", () => void shutdown());
process.on("SIGINT", () => void shutdown());
