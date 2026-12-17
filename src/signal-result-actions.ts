import { createHash } from "node:crypto";
import { Kafka, type Producer } from "kafkajs";
import type { PoolClient } from "pg";
import { z } from "zod";
import { config } from "./config.js";
import { withPeriodicHeartbeat } from "./consumer.js";
import { pool, withWorkspace } from "./db.js";
import { previewNotification, pilotPipelineDefinition } from "./result-pipeline.js";
import { lockSignalWorkspaceAccess } from "./signal-answer.js";

const handler = "signal-preview-result-actions";
const requestTopic = "signal.preview.result-actions.requests.v1";
const responseTopic = "signal.preview.result-actions.responses.v1";
const notificationTopic = "signal.preview.result-actions.notifications.v1";
const uuid = z.uuid();
const principalSchema = z.string().regex(/^google:[A-Za-z0-9_-]{1,128}$/);
const identity = z.object({ workspaceId: uuid, projectId: uuid, verified_email: z.email().max(254) });
const scopedRequest = z.object({
  spec_version: z.literal("async.request.v1"),
  request_id: z.uuidv4(),
  client_id: principalSchema,
  route: z.object({ handler: z.literal(handler), operation: z.enum(["load", "save", "preview", "test"]) }),
  options: z.object({ reply_topic: z.literal(responseTopic), expires_at: z.iso.datetime({ offset: true }) }),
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
};
type Workflow = { id: string; name: string; definition: unknown; enabled: boolean; revision: number; principal_id: string };
type Scope = { workspaceId: string; projectId: string };
type Request = z.infer<typeof scopedRequest>;
class UserError extends Error {}

const resultQuery = `SELECT aa.id, a.title, left(aa.summary_text, 2000) AS summary, aa.confidence,
  sc.source_type_key AS source, a.canonical_url AS url
  FROM research.artifact_analyses aa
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
  };
}

async function resultById(client: PoolClient, scope: Scope, id: string): Promise<Result> {
  const { rows: [result] } = await client.query<Result>(resultQuery + " AND aa.id = $3", [scope.workspaceId, scope.projectId, id]);
  if (!result) throw new UserError("That result is no longer available in this project.");
  return result;
}

async function workflowFor(client: PoolClient, scope: Scope, principal: string): Promise<Workflow | undefined> {
  const { rows } = await client.query<Workflow>(
    `SELECT id, name, definition, enabled, revision, principal_id
       FROM research.result_action_workflows
      WHERE workspace_id = $1 AND project_id = $2 AND principal_id = $3 FOR UPDATE`,
    [scope.workspaceId, scope.projectId, principal],
  );
  return rows[0];
}

async function stageRun(client: PoolClient, scope: Scope, workflow: Workflow, resultId: string,
  kind: "automatic" | "test", key: string, message: { subject: string; body: string }): Promise<void> {
  await client.query(
    `INSERT INTO research.result_action_runs
        (workspace_id, project_id, workflow_id, workflow_revision, result_id, kind, idempotency_key, subject, body)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
     ON CONFLICT (idempotency_key) DO NOTHING`,
    [scope.workspaceId, scope.projectId, workflow.id, workflow.revision, resultId, kind, key, message.subject, message.body],
  );
}

export async function stagePreviewResultNotification(client: PoolClient, scope: Scope, resultId: string): Promise<void> {
  const { rows } = await client.query<Workflow>(
    `SELECT f.id, f.name, f.definition, f.enabled, f.revision, f.principal_id
       FROM research.result_action_workflows f
       JOIN research.workspaces w ON w.id = f.workspace_id
       JOIN research.projects p ON p.id = f.project_id AND p.workspace_id = w.id
      WHERE f.workspace_id = $1 AND f.project_id = $2 AND f.enabled
        AND w.status = 'active' AND p.status = 'active'
        AND w.workspace_key = 'billing-preview-' || w.id::text
        AND w.metadata ? 'billing_preview_binding'
      FOR UPDATE OF f`, [scope.workspaceId, scope.projectId],
  );
  if (!rows.length) return;
  const result = await resultById(client, scope, resultId);
  for (const workflow of rows) {
    if (!await activePreviewOwner(client, scope.workspaceId, workflow.principal_id)) continue;
    const preview = (() => {
      try { return previewNotification(workflow.definition, resultFields(result)); }
      catch { console.warn("[signal-result-actions] result fields did not resolve to a notification"); return null; }
    })();
    if (preview?.message) await stageRun(client, scope, workflow, resultId, "automatic",
      `signal-result:${workflow.id}:${resultId}`, preview.message);
  }
}

async function activePreviewOwner(client: PoolClient, workspaceId: string, principal: string): Promise<boolean> {
  // Keep the same lock order as the saved-result transaction and project/workspace cleanup.
  const key = "billing-preview-" + workspaceId;
  const binding = createHash("sha256").update(JSON.stringify(["preview", workspaceId, principal])).digest("hex");
  const check = await client.query(
    `SELECT 1 FROM research.workspaces WHERE id=$1 AND status='active' AND workspace_key=$2
      AND metadata->>'billing_preview_binding'=$3 AND research.is_active_workspace_user(id,$4,true)`,
    [workspaceId,key,binding,principal],
  );
  return check.rowCount === 1;
}

export async function handleSignalResultRequest(event: Request) {
  const { client_id: principal, route, payload, request_id: id } = event;
  const workspace = identity.parse({
    workspaceId: payload.workspaceId, projectId: payload.projectId, verified_email: payload.verified_email,
  });
  return withWorkspace(workspace.workspaceId, async (client) => {
    await lockSignalWorkspaceAccess(client, "preview", workspace.workspaceId, principal);
    const project = await client.query("SELECT 1 FROM research.projects WHERE id=$1 AND workspace_id=$2 AND status='active'",
      [workspace.projectId, workspace.workspaceId]);
    if (!project.rowCount) throw new UserError("Select an active preview project.");
    if (route.operation === "load") {
      const workflow = await workflowFor(client, workspace, principal);
      const [results, runs] = await Promise.all([
        client.query<Result>(resultQuery + " ORDER BY aa.created_at DESC, aa.id DESC LIMIT 20", [workspace.workspaceId,workspace.projectId]),
        workflow ? client.query(
          `SELECT id, status, kind, created_at AS "createdAt" FROM research.result_action_runs
            WHERE workspace_id=$1 AND workflow_id=$2 ORDER BY created_at DESC LIMIT 10`, [workspace.workspaceId,workflow.id])
          : Promise.resolve({ rows: [] }),
      ]);
      return { workflow, results: results.rows.map(({ id, title }) => ({ id, title: title || "Research result" })), runs: runs.rows };
    }
    if (route.operation === "save") {
      const { name, definition, enabled, revision } = saveDefinition.parse(payload);
      const values = [workspace.workspaceId, workspace.projectId, principal, workspace.verified_email, name, JSON.stringify(definition), enabled];
      const workflow = await client.query<Workflow>(revision === 0
        ? `INSERT INTO research.result_action_workflows (workspace_id,project_id,principal_id,recipient_email,name,definition,enabled)
           VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7) ON CONFLICT (workspace_id,project_id,principal_id) DO NOTHING
           RETURNING id,name,definition,enabled,revision,principal_id`
        : `UPDATE research.result_action_workflows SET recipient_email=$4,name=$5,definition=$6::jsonb,enabled=$7,revision=revision+1,updated_at=now()
           WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND revision=$8
           RETURNING id,name,definition,enabled,revision,principal_id`,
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
    const workflow = await workflowFor(client, workspace, principal);
    if (!workflow || workflow.revision !== input.revision) throw new UserError("Save the current workflow before sending a test.");
    const result = await resultById(client, workspace, input.resultId);
    const { message } = previewNotification(workflow.definition, resultFields(result));
    if (!message) throw new UserError("This result does not match the workflow criteria.");
    // A test uses the current authenticated recipient and shares the same outbox as automatic runs.
    await client.query("UPDATE research.result_action_workflows SET recipient_email=$1 WHERE id=$2", [workspace.verified_email, workflow.id]);
    await stageRun(client, workspace, workflow, result.id, "test", `signal-result-test:${id}`, message);
    return { status: "pending", test: true };
  });
}

export async function publishPendingResultNotifications(producer: Producer): Promise<void> {
  const { rows } = await pool.query<{ workspace_id: string; run_id: string }>("SELECT * FROM research.pending_preview_result_actions()");
  for (const { workspace_id: workspaceId, run_id: runId } of rows) {
    await withWorkspace(workspaceId, async (client) => {
      await client.query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", ["billing-preview-" + workspaceId]);
      const { rows: [pending] } = await client.query<{
        id: string; project_id: string; result_id: string; workflow_revision: number; kind: "test" | "automatic";
        subject: string; body: string; enabled: boolean; revision: number; principal_id: string; recipient_email: string;
      }>(`SELECT r.id, r.project_id, r.result_id, r.workflow_revision, r.kind, r.subject, r.body,
                 f.enabled, f.revision, f.principal_id, f.recipient_email
            FROM research.result_action_runs r
            JOIN research.result_action_workflows f ON f.id=r.workflow_id AND f.workspace_id = r.workspace_id AND f.project_id=r.project_id
            JOIN research.projects p ON p.id=r.project_id AND p.workspace_id=r.workspace_id
           WHERE r.id=$1 AND r.workspace_id=$2 AND r.status='pending' AND p.status='active'
           FOR UPDATE OF r, f SKIP LOCKED`, [runId, workspaceId]);
      if (!pending) return;
      if (!await activePreviewOwner(client, workspaceId, pending.principal_id)
          || pending.revision !== pending.workflow_revision || (pending.kind === "automatic" && !pending.enabled)) {
        await client.query("UPDATE research.result_action_runs SET status='cancelled' WHERE id=$1", [runId]);
        return;
      }
      await producer.send({ topic: notificationTopic, timeout: 4000, messages: [{ key: runId, value: JSON.stringify({
        schema_version: 1, release_channel: "preview", run_id: runId, kind: pending.kind,
        recipient_email: pending.recipient_email, subject: pending.subject, body: pending.body,
      }) }] });
      await client.query("UPDATE research.result_action_runs SET status='queued', queued_at=now() WHERE id=$1", [runId]);
    });
  }
}

export async function startSignalResultActions(): Promise<() => Promise<void>> {
  const username = process.env.SIGNAL_PREVIEW_KAFKA_USERNAME;
  const password = process.env.SIGNAL_PREVIEW_KAFKA_PASSWORD;
  if (username !== "signal-preview-openwebui-identity-caller" || !password) throw new Error("Missing scoped Signal preview Kafka credentials");
  const kafka = new Kafka({
    clientId: handler, brokers: config.kafkaBrokers, ssl: config.KAFKA_SECURITY_PROTOCOL === "SASL_SSL",
    sasl: { mechanism: "scram-sha-256", username, password }, retry: { retries: 2 },
  });
  const producer = kafka.producer({ allowAutoTopicCreation: false });
  const consumer = kafka.consumer({ groupId: handler + "-v1", allowAutoTopicCreation: false });
  await producer.connect();
  try {
    await consumer.connect();
    await consumer.subscribe({ topic: requestTopic, fromBeginning: true });
    await consumer.run({ eachMessage: async ({ message, heartbeat }) => {
      let value: unknown;
      try { value = JSON.parse(message.value?.toString() ?? "null"); } catch { return; }
      const parsed = scopedRequest.safeParse(value);
      if (!parsed.success || Date.parse(parsed.data.options.expires_at) <= Date.now()) return;
      const event = parsed.data;
      await withPeriodicHeartbeat(async () => {
        let response: object;
        try {
          response = { status: "succeeded", response_payload: await handleSignalResultRequest(event) };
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
    inFlight ??= publishPendingResultNotifications(producer).catch(() => {
      console.warn("[signal-result-actions] notification handoff delayed");
    }).finally(() => { inFlight = undefined; });
  }, 3000);
  timer.unref();
  return async () => {
    clearInterval(timer);
    await inFlight;
    await Promise.allSettled([consumer.disconnect(), producer.disconnect()]);
  };
}
