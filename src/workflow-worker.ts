import { createHash } from "node:crypto";
import { z } from "zod";
import type { Producer } from "kafkajs";
import type { PoolClient } from "pg";
import { pool, withWorkspace } from "./db.js";
import { lockSignalWorkspaceAccess, WorkspaceUnavailable, type SignalReleaseChannel } from "./signal-answer.js";
import { apiWorkflowDefinition, executeApiWorkflow, WorkflowStepError } from "./workflow-http.js";

type Scope = { workspaceId: string; projectId: string };
const apiDefinitionFields = "id,name,definition,enabled,revision";

export const saveApiWorkflowSchema = z.strictObject({
  workspaceId: z.uuid(),
  projectId: z.uuid(),
  verified_email: z.email().max(254),
  name: z.string().trim().min(1).max(100),
  definition: apiWorkflowDefinition,
  enabled: z.boolean(),
  revision: z.number().int().min(0).max(2147483646),
});

export async function loadApiWorkflow(client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel) {
  const { rows: [workflow] } = await client.query(
    `SELECT ${apiDefinitionFields} FROM research.api_workflows
      WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4`,
    [scope.workspaceId, scope.projectId, principal, channel],
  );
  const runs = workflow ? (await client.query(
    `SELECT id,status,output,error_code AS error,created_at AS "createdAt" FROM research.api_workflow_runs
      WHERE workspace_id=$1 AND workflow_id=$2 AND release_channel=$3 ORDER BY created_at DESC,id DESC LIMIT 10`,
    [scope.workspaceId, workflow.id, channel],
  )).rows : [];
  return { apiWorkflow: workflow ?? null, apiRuns: runs, apiReleaseChannel: channel };
}

export async function saveApiWorkflow(
  client: PoolClient, input: z.infer<typeof saveApiWorkflowSchema>, principal: string, channel: SignalReleaseChannel,
) {
  const values = [input.workspaceId, input.projectId, principal, channel, input.name, JSON.stringify(input.definition),
    input.enabled];
  const { rows: [workflow] } = await client.query(input.revision === 0
    ? `INSERT INTO research.api_workflows (workspace_id,project_id,principal_id,release_channel,name,definition,enabled)
       VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7)
       ON CONFLICT (workspace_id,project_id,principal_id,release_channel) DO NOTHING RETURNING ${apiDefinitionFields}`
    : `UPDATE research.api_workflows SET name=$5,definition=$6::jsonb,enabled=$7,
         revision=revision+1
       WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4 AND revision=$8
       RETURNING ${apiDefinitionFields}`,
    input.revision === 0 ? values : [...values, input.revision]);
  return workflow;
}

const dispatch = z.strictObject({
  version: z.literal(1), workspaceId: z.uuid(), runId: z.uuid(), channel: z.enum(["preview", "production"]),
});
type Dispatch = z.infer<typeof dispatch>;
type Input = Parameters<typeof executeApiWorkflow>[1];

export function apiWorkflowTopic(channel: SignalReleaseChannel) {
  return `signal.${channel}.api-workflow-runs.v1`;
}

async function claim(event: Dispatch) {
  return withWorkspace(event.workspaceId, async (client) => {
    const { rows: [owner] } = await client.query<{ principal_id: string }>(
      `SELECT f.principal_id FROM research.api_workflow_runs r JOIN research.api_workflows f ON f.id=r.workflow_id
        WHERE r.id=$1 AND r.workspace_id=$2 AND f.workspace_id=$2 AND r.release_channel=$3 AND f.release_channel=$3 AND r.status='queued'`,
      [event.runId, event.workspaceId, event.channel],
    );
    if (!owner) return;
    try {
      await lockSignalWorkspaceAccess(client, event.channel, event.workspaceId, owner.principal_id);
    } catch (error) {
      if (!(error instanceof WorkspaceUnavailable)) throw error;
      await client.query(
        "UPDATE research.api_workflow_runs SET status='cancelled',finished_at=now() WHERE id=$1 AND status='queued'",
        [event.runId],
      );
      return;
    }
    const { rows: [run] } = await client.query<{ input: Input; definition: unknown; eligible: boolean }>(
      `SELECT r.input, f.definition, (w.status='active' AND p.status='active' AND f.enabled
            AND f.revision=r.workflow_revision
            AND research.result_action_workspace_channel(w.id,w.workspace_key,w.metadata)=$3
            AND research.is_active_workspace_user(w.id,f.principal_id,$3='preview')) IS TRUE AS eligible
        FROM research.api_workflow_runs r JOIN research.api_workflows f ON f.id=r.workflow_id AND f.workspace_id=r.workspace_id
        JOIN research.workspaces w ON w.id=r.workspace_id
        JOIN research.projects p ON p.id=f.project_id AND p.workspace_id=r.workspace_id
       WHERE r.id=$1 AND r.workspace_id=$2 AND r.release_channel=$3 AND f.release_channel=$3 AND r.status='queued'
       FOR UPDATE OF r, f`, [event.runId, event.workspaceId, event.channel],
    );
    if (!run) return;
    if (!run.eligible) {
      await client.query("UPDATE research.api_workflow_runs SET status='cancelled',finished_at=now() WHERE id=$1", [event.runId]);
      return;
    }
    // Commit before calling the remote service. Broker redelivery will never repeat an ambiguous POST.
    await client.query("UPDATE research.api_workflow_runs SET status='running',started_at=now() WHERE id=$1", [event.runId]);
    return run;
  });
}

export async function handleApiWorkflowDispatch(
  channel: SignalReleaseChannel, data: unknown, execute = executeApiWorkflow,
) {
  const parsed = dispatch.safeParse(data);
  if (!parsed.success || parsed.data.channel !== channel) return;
  const event = parsed.data;
  const run = await claim(event);
  if (!run) return;
  let output: Awaited<ReturnType<typeof executeApiWorkflow>> | null = null;
  let error: string | null = null;
  try { output = await execute(run.definition, run.input, event.runId); }
  catch (cause) { error = cause instanceof WorkflowStepError ? cause.code : "workflow_step_failed"; }
  const ambiguous = error === "remote_request_failed" || error === "remote_response_interrupted";
  const status = ambiguous ? "indeterminate" : error ? "failed" : "succeeded";
  await withWorkspace(event.workspaceId, async (client) => {
    await client.query(
      `UPDATE research.api_workflow_runs SET status=$2, output=$3::jsonb, error_code=$4, finished_at=now()
        WHERE id=$1 AND status='running' AND release_channel=$5`,
      [event.runId, status, JSON.stringify(output), error, channel],
    );
  });
}

const scopeFields = { workspaceId: z.uuid(), projectId: z.uuid(), workflowId: z.uuid() };

export async function listIntegrationWorkflows(
  client: PoolClient, workspaceId: string, principal: string, channel: SignalReleaseChannel,
) {
  const { rows } = await client.query(
    `SELECT f.id, f.name, f.project_id AS "projectId", p.name AS "projectName"
       FROM research.api_workflows f
       JOIN research.projects p ON p.id=f.project_id AND p.workspace_id=f.workspace_id
      WHERE f.workspace_id=$1 AND f.principal_id=$2 AND f.release_channel=$3 AND p.status='active'
      ORDER BY p.name, f.name, f.id LIMIT 200`,
    [workspaceId, principal, channel],
  );
  return { workflows: rows };
}
export const startWorkflowSchema = z.strictObject({
  ...scopeFields,
  idempotencyKey: z.string().regex(/^[a-zA-Z0-9._:-]{1,128}$/),
  input: z.record(z.string().min(1).max(64), z.json()),
});
export const readWorkflowSchema = z.strictObject({ ...scopeFields, runId: z.uuid() });

export async function startGraphqlWorkflow(
  client: PoolClient, input: z.infer<typeof startWorkflowSchema>, principal: string, channel: SignalReleaseChannel,
  integrationId?: string,
) {
  const key = integrationId
    ? "~" + createHash("sha256").update(JSON.stringify([integrationId, input.idempotencyKey])).digest("hex")
    : input.idempotencyKey;
  const { rows: [workflow] } = await client.query<{ enabled: boolean; revision: number; definition: unknown }>(
    `SELECT enabled,revision,definition FROM research.api_workflows
      WHERE id=$1 AND workspace_id=$2 AND project_id=$3 AND principal_id=$4 AND release_channel=$5 FOR UPDATE`,
    [input.workflowId, input.workspaceId, input.projectId, principal, channel],
  );
  if (!workflow) return { error: "workflow_unavailable" };
  const body = JSON.stringify(input.input);
  if (Buffer.byteLength(body) > 8192) return { error: "workflow_input_too_large" };
  const { rows: [existing] } = await client.query<{ id: string; status: string; same_input: boolean }>(
    `SELECT id,status,input=$4::jsonb AS same_input FROM research.api_workflow_runs
      WHERE workspace_id=$1 AND workflow_id=$2 AND idempotency_key=$3 AND release_channel=$5
        AND integration_id IS NOT DISTINCT FROM $6::uuid`,
    [input.workspaceId, input.workflowId, key, body, channel, integrationId ?? null],
  );
  if (existing) return existing.same_input
    ? { runId: existing.id, status: existing.status }
    : { error: "idempotency_key_conflict" };
  if (!workflow.enabled) return { error: "workflow_paused" };
  const definition = apiWorkflowDefinition.parse(workflow.definition);
  if (!Object.hasOwn(input.input, definition.inputField)) return { error: "required_input_missing" };
  if (Object.keys(input.input).length !== 1) return { error: "unexpected_input_fields" };

  const { rows: [limits] } = await client.query<{ runs: number; pending: number; bytes: number }>(
    `SELECT count(*) FILTER (WHERE created_at > now() - interval '1 hour')::int AS runs,
            count(*) FILTER (WHERE status IN ('queued','running'))::int AS pending,
            octet_length(($3::jsonb)::text) AS bytes
      FROM research.api_workflow_runs WHERE workspace_id=$1 AND workflow_id=$2 AND release_channel=$4
        AND (created_at > now() - interval '1 hour' OR status IN ('queued','running'))`,
    [input.workspaceId, input.workflowId, body, channel],
  );
  if (!limits || limits.bytes > 8192) return { error: "workflow_input_too_large" };
  if (limits.runs >= 60 || limits.pending >= 10) return { error: "workflow_run_limit" };
  const { rows: [run] } = await client.query<{ runId: string; status: string }>(
    `INSERT INTO research.api_workflow_runs (workspace_id,workflow_id,workflow_revision,release_channel,idempotency_key,input,integration_id)
      VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7) RETURNING id AS "runId",status`,
    [input.workspaceId, input.workflowId, workflow.revision, channel, key, body, integrationId ?? null],
  );
  return run!;
}

export async function readGraphqlWorkflowRun(
  client: PoolClient, input: z.infer<typeof readWorkflowSchema>, principal: string, channel: SignalReleaseChannel,
  integrationId?: string,
) {
  const { rows: [run] } = await client.query(
    `SELECT r.id AS "runId",r.status,r.output,r.error_code AS error
      FROM research.api_workflow_runs r JOIN research.api_workflows f ON f.id=r.workflow_id AND f.workspace_id=r.workspace_id
      WHERE r.id=$1 AND r.workspace_id=$2 AND f.project_id=$3 AND f.id=$4 AND f.principal_id=$5
        AND f.release_channel=$6 AND r.release_channel=$6 AND ($7::uuid IS NULL OR r.integration_id=$7)`,
    [input.runId, input.workspaceId, input.projectId, input.workflowId, principal, channel, integrationId ?? null],
  );
  return run ?? { error: "run_unavailable" };
}

export async function publishPendingGraphqlWorkflows(channel: SignalReleaseChannel, producer: Producer) {
  const { rows } = await pool.query<{ run_id: string; workspace_id: string }>(
    "SELECT * FROM research.pending_graphql_workflow_runs($1)", [channel],
  );
  for (const { run_id: runId, workspace_id: workspaceId } of rows) {
    await withWorkspace(workspaceId, async (client) => {
      const run = await client.query(
        `SELECT 1 FROM research.api_workflow_runs WHERE id=$1 AND workspace_id=$2 AND release_channel=$3
          AND status='queued' AND dispatched_at IS NULL FOR UPDATE SKIP LOCKED`,
        [runId, workspaceId, channel],
      );
      if (!run.rowCount) return;
      await producer.send({
        topic: apiWorkflowTopic(channel), timeout: 4000,
        messages: [{ key: runId, value: JSON.stringify({ version: 1, channel, workspaceId, runId }) }],
      });
      await client.query("UPDATE research.api_workflow_runs SET dispatched_at=now() WHERE id=$1", [runId]);
    });
  }
}
