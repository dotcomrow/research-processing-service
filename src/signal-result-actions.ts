import { createHash } from "node:crypto";
import { Kafka, type Producer } from "kafkajs";
import type { PoolClient } from "pg";
import { z } from "zod";
import { config } from "./config.js";
import { withPeriodicHeartbeat } from "./consumer.js";
import { pool, withWorkspace } from "./db.js";
import {
  advancePendingFindingWorkflows, loadFindingWorkflows, queueFindingWorkflow, runFindingWorkflowInput,
  saveFindingWorkflow, saveFindingWorkflowInput,
} from "./finding-workflows.js";
import {
  apiWorkflowTopic, handleApiWorkflowDispatch, listIntegrationWorkflows, loadApiWorkflow, publishPendingGraphqlWorkflows, readGraphqlWorkflowRun,
  readWorkflowSchema, saveApiWorkflow, saveApiWorkflowSchema, startGraphqlWorkflow, startWorkflowSchema,
} from "./workflow-worker.js";
import { previewNotification, pilotPipelineDefinition } from "./result-pipeline.js";
import { datasetConfiguration } from "./dataset-workflow.js";
import { listDatasetHandoffTargets, validDatasetHandoff, datasetPreviewInput, datasetSaveInput, loadDatasetWorkflow, previewProjectDataset, saveDatasetWorkflow, queueDatasetRun, datasetResultsInput, readDatasetResults } from "./dataset-workflow-store.js";
import { listDatasetIntegrations, saveDatasetIntegration, saveDatasetIntegrationInput, validDatasetIntegrations } from "./dataset-integrations.js";
import { advanceDatasetRuns } from "./dataset-run.js";
import { readReviewEvidence } from "./review-evidence.js";
import { lockSignalWorkspaceAccess, type SignalReleaseChannel } from "./signal-answer.js";

function routeFor(channel: SignalReleaseChannel) {
  return {
    handler: `signal-${channel}-result-actions`,
    requestTopic: `signal.${channel}.result-actions.requests.v1`,
    responseTopic: `signal.${channel}.result-actions.responses.v1`,
    notificationTopic: `signal.${channel}.result-actions.notifications.v1`,
  };
}

const uuid = z.uuid();
const principalSchema = z.string().regex(/^google:[A-Za-z0-9_-]{1,128}$/);
const projectScope = z.object({ workspaceId: uuid, projectId: uuid });
const identity = projectScope.extend({ verified_email: z.email().max(254) });
const integrationIdentity = z.strictObject({ id: z.uuidv4(), owner: principalSchema });
const integrationPrincipal = z.string().regex(/^signal-integration:[0-9a-f-]{36}$/);
const scopedRequest = z.object({
  spec_version: z.literal("async.request.v1"),
  request_id: z.uuidv4(),
  client_id: z.union([principalSchema, integrationPrincipal]),
  integration: integrationIdentity.optional(),
  route: z.object({
    handler: z.string(),
    operation: z.enum(["load", "save", "preview", "test", "api-save", "api-run", "api-run-status", "api-integration-workflows", "finding-load", "finding-save", "finding-run", "dataset-load", "dataset-save", "dataset-preview", "dataset-run", "dataset-results", "dataset-integrations", "dataset-integration-save", "dataset-handoff-targets", "dataset-validate-configuration"]),
  }),
  options: z.object({ reply_topic: z.string(), expires_at: z.iso.datetime({ offset: true }) }),
  payload: z.record(z.string(), z.unknown()),
});
const saveDefinition = identity.extend({
  name: z.string().trim().min(1).max(100),
  definition: pilotPipelineDefinition,
  enabled: z.boolean(),
  revision: z.number().int().min(0).max(2147483646),
}).strict();
const savedResultPreview = identity.extend({ resultId: uuid, definition: pilotPipelineDefinition }).strict();
const savedResultTest = identity.extend({ resultId: uuid, revision: z.number().int().positive() }).strict();

type Result = {
  id: string;
  title: string | null;
  summary: string | null;
  confidence: string | number | null;
  source: string;
  url: string | null;
  custom_extraction: unknown;
};
type Workflow = { id: string; name: string; definition: unknown; enabled: boolean; revision: number; principal_id: string; release_channel: SignalReleaseChannel };
type Scope = { workspaceId: string; projectId: string };
type Request = z.infer<typeof scopedRequest>;
class UserError extends Error {}

const resultFrom = `FROM research.artifact_analyses aa
  JOIN research.artifacts a ON a.id = aa.artifact_id AND a.workspace_id = aa.workspace_id AND a.project_id = aa.project_id
  JOIN research.source_connections sc ON sc.id = a.source_connection_id AND sc.workspace_id = aa.workspace_id
  WHERE aa.workspace_id = $1 AND aa.project_id = $2 AND aa.analysis_type = 'research-analysis'`;

function resultFields(result: Result) {
  return {
    title: result.title || "Research result",
    summary: result.summary || "",
    confidence: result.confidence === null ? null : Number(result.confidence),
    source: result.source,
    url: result.url,
    ...readReviewEvidence(result.custom_extraction),
  };
}

async function resultById(client: PoolClient, scope: Scope, id: string): Promise<Result> {
  const { rows: [result] } = await client.query<Result>(
    `SELECT aa.id, a.title, left(aa.summary_text, 2000) AS summary, aa.confidence,
            sc.source_type_key AS source, a.canonical_url AS url, aa.result->'custom_extraction' AS custom_extraction
      ${resultFrom} AND aa.id = $3`, [scope.workspaceId, scope.projectId, id]);
  if (!result) throw new UserError("That result is no longer available in this project.");
  return result;
}

async function workflowFor(client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel): Promise<Workflow | undefined> {
  const { rows } = await client.query<Workflow>(
    `SELECT id, name, definition, enabled, revision, principal_id, release_channel
       FROM research.result_action_workflows
      WHERE workspace_id = $1 AND project_id = $2 AND principal_id = $3 AND release_channel = $4 FOR UPDATE`,
    [scope.workspaceId, scope.projectId, principal, channel],
  );
  return rows[0];
}

async function stageRun(client: PoolClient, scope: Scope, workflow: Workflow, resultId: string,
  kind: "automatic" | "test", key: string, message: { subject: string; body: string }): Promise<void> {
  await client.query(
    `INSERT INTO research.result_action_runs
        (workspace_id, project_id, workflow_id, workflow_revision, result_id, kind, idempotency_key, subject, body, release_channel)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
     ON CONFLICT (idempotency_key) DO NOTHING`,
    [scope.workspaceId, scope.projectId, workflow.id, workflow.revision, resultId, kind, key, message.subject, message.body, workflow.release_channel],
  );
}

export async function stageResultNotification(client: PoolClient, scope: Scope, resultId: string): Promise<void> {
  const { rows } = await client.query<Workflow>(
    `SELECT f.id, f.name, f.definition, f.enabled, f.revision, f.principal_id, f.release_channel
       FROM research.result_action_workflows f
       JOIN research.workspaces w ON w.id = f.workspace_id
       JOIN research.projects p ON p.id = f.project_id AND p.workspace_id = w.id
      WHERE f.workspace_id = $1 AND f.project_id = $2 AND f.enabled
        AND w.status = 'active' AND p.status = 'active'
        AND research.result_action_workspace_channel(w.id, w.workspace_key, w.metadata) = f.release_channel
      FOR UPDATE OF f`, [scope.workspaceId, scope.projectId],
  );
  if (!rows.length) return;
  const result = await resultById(client, scope, resultId);
  for (const workflow of rows) {
    if (!await activeWorkflowUser(client, scope.workspaceId, workflow.principal_id, workflow.release_channel)) continue;
    const preview = (() => {
      try { return previewNotification(workflow.definition, resultFields(result)); }
      catch { console.warn("[signal-result-actions] result fields did not resolve to a notification"); return null; }
    })();
    if (preview?.message) await stageRun(client, scope, workflow, resultId, "automatic",
      `signal-result:${workflow.id}:${resultId}`, preview.message);
  }
}

async function activeWorkflowUser(client: PoolClient, workspaceId: string, principal: string, channel: SignalReleaseChannel): Promise<boolean> {
  const preview = channel === "preview";
  const binding = createHash("sha256").update(JSON.stringify(["preview", workspaceId, principal])).digest("hex");
  const check = await client.query(
    `SELECT 1 FROM research.workspaces WHERE id=$1 AND status='active'
      AND research.result_action_workspace_channel(id, workspace_key, metadata)=$4
      AND (NOT $5::boolean OR metadata->>'billing_preview_binding'=$3)
      AND research.is_active_workspace_user(id,$2,$5)`,
    [workspaceId, principal, binding, channel, preview],
  );
  return check.rowCount === 1;
}

export async function handleSignalResultRequest(channel: SignalReleaseChannel, event: Request) {
  const trustedRoute = routeFor(channel);
  if (event.route.handler !== trustedRoute.handler || event.options.reply_topic !== trustedRoute.responseTopic) {
    throw new UserError("This request belongs to a different Signal environment.");
  }
  const { client_id: caller, integration, route, payload, request_id: id } = event;
  const principal = integration?.owner ?? caller;
  const workflowInvocation = route.operation === "api-run" || route.operation === "api-run-status";
  const validCaller = integration
    ? caller === `signal-integration:${integration.id}` && workflowInvocation
    : principalSchema.safeParse(caller).success;
  if (!validCaller) throw new UserError("This caller cannot use the requested Signal operation.");
  const workspace = projectScope.parse(payload);
  return withWorkspace(workspace.workspaceId, async (client) => {
    await lockSignalWorkspaceAccess(client, channel, workspace.workspaceId, principal);
    if (!await activeWorkflowUser(client, workspace.workspaceId, principal, channel)) {
      throw new UserError("This workspace is unavailable in the current Signal environment.");
    }
    const project = await client.query("SELECT 1 FROM research.projects WHERE id=$1 AND workspace_id=$2 AND status='active'",
      [workspace.projectId, workspace.workspaceId]);
    if (!project.rowCount) throw new UserError("Select an active project.");
    if (route.operation === "dataset-integrations") {
      return { integrations: await listDatasetIntegrations(client, workspace.workspaceId, principal, channel) };
    }
    if (route.operation === "dataset-integration-save") {
      const input = saveDatasetIntegrationInput.parse(payload);
      // Serialize edits and creation for this owner to keep the integration limit consistent.
      await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        [JSON.stringify(["dataset-integrations", workspace.workspaceId, principal, channel])]);
      let integration;
      try {
        integration = await saveDatasetIntegration(client, workspace.workspaceId, principal, channel, input);
      } catch (error) {
        if ((error as { code?: string }).code !== "23505") throw error;
        throw new UserError("The integration name is already in use.");
      }
      if (!integration) throw new UserError("The integration name is already in use, the integration list is full, or the saved integration changed.");
      return { integration };
    }
    if (route.operation === "dataset-handoff-targets") {
      return { workflows: await listDatasetHandoffTargets(client, workspace, principal, channel) };
    }
    if (route.operation === "dataset-validate-configuration") {
      const configuration = datasetConfiguration.safeParse(payload.configuration);
      if (!configuration.success) {
        const issue = configuration.error.issues[0];
        throw new UserError(issue ? `${issue.path.join(".") || "Configuration"} — ${issue.message}` : "Invalid workflow configuration.");
      }
      return { configuration: configuration.data };
    }
    if (route.operation === "dataset-load") return loadDatasetWorkflow(client, workspace, principal, channel);
    if (route.operation === "dataset-run") {
      const result = await queueDatasetRun(client, workspace, principal, channel, z.number().int().positive().parse(payload.revision));
      if (result.datasetWorkflow?.definition && (result.datasetWorkflow.definition as { trigger?: string }).trigger === "workflow" &&
          !["queued", "running"].includes(result.datasetWorkflow.run_status)) {
        throw new UserError("This workflow starts after another workflow finishes.");
      }
      return result;
    }
    if (route.operation === "dataset-results") return readDatasetResults(client,workspace,principal,channel,datasetResultsInput.parse(payload));
    if (route.operation === "dataset-preview") {
      try { return await previewProjectDataset(client, workspace, datasetPreviewInput.parse(payload).definition); }
      catch (error) {
        if (error instanceof Error && error.message === "dataset_source_fields_too_large") {
          throw new UserError("A record exceeds the structured source field size limit. Select fewer or smaller fields.");
        }
        throw error;
      }
    }
    if (route.operation === "dataset-save") {
      const input = datasetSaveInput.parse(payload);
      if (!await validDatasetIntegrations(client, workspace.workspaceId, principal, channel, input.definition)) {
        throw new UserError("Select a current, enabled integration for each Run Integration step.");
      }
      if (input.definition.then && !await validDatasetHandoff(client, workspace, principal, channel, input.definition.then)) {
        throw new UserError("Choose a current workflow that accepts input from another workflow.");
      }
      const saved = await saveDatasetWorkflow(client, workspace, principal, channel, input);
      if (!saved) throw new UserError("This workflow changed. Reload before saving.");
      return { datasetWorkflow: saved };
    }
    if (route.operation === "finding-load") {
      return loadFindingWorkflows(client, workspace, principal, channel);
    }
    if (route.operation === "finding-save") {
      const saved = await saveFindingWorkflow(client, workspace, principal, channel, saveFindingWorkflowInput.parse(payload));
      if (!saved) throw new UserError("This finding workflow changed. Reload it before saving again.");
      return { findingWorkflow: saved };
    }
    if (route.operation === "finding-run") {
      const recipient = identity.parse(payload).verified_email;
      const result = await queueFindingWorkflow(client, workspace, principal, channel, id, recipient, runFindingWorkflowInput.parse(payload));
      if (result.error) throw new UserError(result.error);
      return result;
    }
    if (route.operation === "api-integration-workflows") {
      return listIntegrationWorkflows(client, workspace.workspaceId, principal, channel);
    }
    if (route.operation === "load") {
      const workflow = await workflowFor(client, workspace, principal, channel);
      const [results, runs, api] = await Promise.all([
        client.query<Pick<Result, "id" | "title">>(`SELECT aa.id, a.title ${resultFrom} ORDER BY aa.created_at DESC, aa.id DESC LIMIT 20`,
          [workspace.workspaceId,workspace.projectId]),
        workflow ? client.query(
          `SELECT id, status, kind, created_at AS "createdAt" FROM research.result_action_runs
            WHERE workspace_id=$1 AND workflow_id=$2 ORDER BY created_at DESC LIMIT 10`, [workspace.workspaceId,workflow.id])
          : Promise.resolve({ rows: [] }),
        loadApiWorkflow(client, workspace, principal, channel),
      ]);
      return { workflow, results: results.rows.map(({ id, title }) => ({ id, title: title || "Research result" })), runs: runs.rows, ...api };
    }
    if (workflowInvocation) {
      const { verified_email: _verifiedEmail, ...input } = payload;
      if (route.operation === "api-run") {
        return startGraphqlWorkflow(client, startWorkflowSchema.parse(input), principal, channel, integration?.id);
      }
      return readGraphqlWorkflowRun(client, readWorkflowSchema.parse(input), principal, channel, integration?.id);
    }
    if (route.operation === "api-save") {
      const input = saveApiWorkflowSchema.parse(payload);
      const apiWorkflow = await saveApiWorkflow(client, input, principal, channel);
      if (!apiWorkflow) throw new UserError("This API workflow changed. Reload it before saving again.");
      return { apiWorkflow };
    }
    if (route.operation === "save") {
      const { name, definition, enabled, revision, verified_email } = saveDefinition.parse(payload);
      const values = [workspace.workspaceId, workspace.projectId, principal, verified_email, name, JSON.stringify(definition), enabled, channel];
      const workflow = await client.query<Workflow>(revision === 0
        ? `INSERT INTO research.result_action_workflows (workspace_id,project_id,principal_id,recipient_email,name,definition,enabled,release_channel)
           VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8) ON CONFLICT (workspace_id,project_id,principal_id) DO NOTHING
           RETURNING id,name,definition,enabled,revision,principal_id,release_channel`
        : `UPDATE research.result_action_workflows SET recipient_email=$4,name=$5,definition=$6::jsonb,enabled=$7,revision=revision+1,updated_at=now()
           WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$8 AND revision=$9
           RETURNING id,name,definition,enabled,revision,principal_id,release_channel`,
        revision === 0 ? values : [...values, revision]);
      if (!workflow.rows[0]) throw new UserError("This workflow changed. Reload it before saving again.");
      return { workflow: workflow.rows[0] };
    }
    if (route.operation === "preview") {
      const input = savedResultPreview.parse(payload);
      const result = await resultById(client, workspace, input.resultId);
      return previewNotification(input.definition, resultFields(result));
    }
    const input = savedResultTest.parse(payload);
    const workflow = await workflowFor(client, workspace, principal, channel);
    if (!workflow || workflow.revision !== input.revision) throw new UserError("Save the current workflow before sending a test.");
    const result = await resultById(client, workspace, input.resultId);
    const { message } = previewNotification(workflow.definition, resultFields(result));
    if (!message) throw new UserError("This result does not match the workflow criteria.");
    // A test uses the current authenticated recipient and shares the same outbox as automatic runs.
    await client.query("UPDATE research.result_action_workflows SET recipient_email=$1 WHERE id=$2", [input.verified_email, workflow.id]);
    await stageRun(client, workspace, workflow, result.id, "test", `signal-result-test:${id}`, message);
    return { status: "pending", test: true };
  });
}

async function publishSignalNotification(
  producer: Producer, channel: SignalReleaseChannel, runId: string, kind: "automatic" | "test",
  recipient: string, subject: string, body: string,
): Promise<void> {
  await producer.send({ topic: routeFor(channel).notificationTopic, timeout: 4000, messages: [{ key: runId, value: JSON.stringify({
    schema_version: 1, release_channel: channel, run_id: runId, kind,
    recipient_email: recipient, subject, body,
  }) }] });
}

export async function publishPendingResultNotifications(channel: SignalReleaseChannel, producer: Producer): Promise<void> {
  const { rows } = await pool.query<{ workspace_id: string; run_id: string }>(
    "SELECT * FROM research.pending_result_actions($1)", [channel],
  );
  for (const { workspace_id: workspaceId, run_id: runId } of rows) {
    await withWorkspace(workspaceId, async (client) => {
      if (channel === "preview") {
        await client.query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", ["billing-preview-" + workspaceId]);
      }
      const { rows: [pending] } = await client.query<{
        id: string; project_id: string; result_id: string; workflow_revision: number; kind: "test" | "automatic";
        subject: string; body: string; enabled: boolean; revision: number; principal_id: string; recipient_email: string;
      }>(`SELECT r.id, r.project_id, r.result_id, r.workflow_revision, r.kind, r.subject, r.body,
                 f.enabled, f.revision, f.principal_id, f.recipient_email
            FROM research.result_action_runs r
            JOIN research.result_action_workflows f ON f.id=r.workflow_id AND f.workspace_id = r.workspace_id AND f.project_id=r.project_id
            JOIN research.projects p ON p.id=r.project_id AND p.workspace_id=r.workspace_id
           WHERE r.id=$1 AND r.workspace_id=$2 AND r.status='pending' AND p.status='active'
             AND r.release_channel=$3 AND f.release_channel=$3
           FOR UPDATE OF r, f SKIP LOCKED`, [runId, workspaceId, channel]);
      if (!pending) return;
      if (!await activeWorkflowUser(client, workspaceId, pending.principal_id, channel)
          || pending.revision !== pending.workflow_revision || (pending.kind === "automatic" && !pending.enabled)) {
        await client.query("UPDATE research.result_action_runs SET status='cancelled' WHERE id=$1", [runId]);
        return;
      }
      await publishSignalNotification(producer, channel, runId, pending.kind, pending.recipient_email, pending.subject, pending.body);
      await client.query("UPDATE research.result_action_runs SET status='queued', queued_at=now() WHERE id=$1", [runId]);
    });
  }
}

export async function startSignalResultActions(channel: SignalReleaseChannel): Promise<() => Promise<void>> {
  const { handler, requestTopic, responseTopic } = routeFor(channel);
  const prefix = `SIGNAL_${channel.toUpperCase()}_KAFKA`;
  const username = process.env[`${prefix}_USERNAME`];
  const password = process.env[`${prefix}_PASSWORD`];
  if (username !== `signal-${channel}-openwebui-identity-caller` || !password) throw new Error("Missing scoped Signal Kafka credentials");
  const kafka = new Kafka({
    clientId: handler, brokers: config.kafkaBrokers, ssl: config.KAFKA_SECURITY_PROTOCOL === "SASL_SSL",
    sasl: { mechanism: "scram-sha-256", username, password }, retry: { retries: 2 },
  });
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  const consumer = kafka.consumer({ groupId: handler + "-v1", allowAutoTopicCreation: false });
  await producer.connect();
  try {
    await consumer.connect();
    const workflowTopic = apiWorkflowTopic(channel);
    await consumer.subscribe({ topics: [requestTopic, workflowTopic], fromBeginning: true });
    await consumer.run({ partitionsConsumedConcurrently: 2, eachMessage: async ({ topic, message, heartbeat }) => {
      let value: unknown;
      try { value = JSON.parse(message.value?.toString() ?? "null"); } catch { return; }
      if (topic === workflowTopic) {
        await withPeriodicHeartbeat(() => handleApiWorkflowDispatch(channel, value), heartbeat);
        return;
      }
      const parsed = scopedRequest.safeParse(value);
      if (!parsed.success || parsed.data.route.handler !== handler || parsed.data.options.reply_topic !== responseTopic
            || Date.parse(parsed.data.options.expires_at) <= Date.now()) return;
      const event = parsed.data;
      await withPeriodicHeartbeat(async () => {
        let response: object;
        try {
          response = { status: "succeeded", response_payload: await handleSignalResultRequest(channel, event) };
        } catch (error) {
          const message = error instanceof UserError ? error.message
            : error instanceof z.ZodError ? "The workflow definition or result is invalid." : "Signal could not complete this request.";
          response = { status: "failed", error_message: message };
        }
        await producer.send({ topic: responseTopic, messages: [{ key: event.request_id, value: JSON.stringify({
          spec_version: "async.response.v1", request_id: event.request_id, client_id: event.client_id, ...response,
        }) }] });
      }, heartbeat);
    } });
  } catch (error) {
    await Promise.allSettled([consumer.disconnect(), producer.disconnect()]);
    throw error;
  }
  let inFlight: Promise<void> | undefined;
  const timer = setInterval(() => {
    inFlight ??= publishPendingResultNotifications(channel, producer).catch(() => {
      console.warn("[signal-result-actions] notification handoff delayed");
    }).finally(() => { inFlight = undefined; });
  }, 3000);
  timer.unref();
  let findingRelay: Promise<void> | undefined;
  const findingTimer = setInterval(() => {
    findingRelay ??= advancePendingFindingWorkflows(channel, (runId, recipient, title, message) =>
      publishSignalNotification(producer, channel, runId, "automatic", recipient, title, message)
    ).catch(() => {
      console.warn("[signal-finding-workflows] relay delayed");
    }).finally(() => { findingRelay = undefined; });
  }, 3000);
  findingTimer.unref();
  let workflowRelay: Promise<void> | undefined;
  let nextCleanup = 0;
  let nextWarning = 0;
  const relay = setInterval(() => {
    workflowRelay ??= (async () => {
      if (Date.now() >= nextCleanup) {
        await pool.query("SELECT research.reap_graphql_workflow_runs($1)", [channel]);
        nextCleanup = Date.now() + 60_000;
      }
      await publishPendingGraphqlWorkflows(channel, producer);
    })().catch(() => {
      if (Date.now() >= nextWarning) {
        console.warn("[signal-result-actions] GraphQL workflow dispatch delayed");
        nextWarning = Date.now() + 60_000;
      }
    }).finally(() => { workflowRelay = undefined; });
  }, 2000);
  relay.unref();
  let datasetRelay: Promise<void> | undefined;
  const datasetTimer = setInterval(() => {
    datasetRelay ??= advanceDatasetRuns(channel).catch(() =>
      console.warn("[signal-dataset-workflows] scheduled evaluation delayed")
    ).finally(() => { datasetRelay = undefined; });
  }, 2000);
  datasetTimer.unref();
  return async () => {
    clearInterval(datasetTimer);
    clearInterval(timer);
    clearInterval(relay);
    clearInterval(findingTimer);
    await Promise.all([inFlight, workflowRelay, findingRelay, datasetRelay]);
    await Promise.allSettled([consumer.disconnect(), producer.disconnect()]);
  };
}

