import { z } from "zod";
import type { PoolClient } from "pg";
import { withWorkspace } from "./db.js";
import { lockSignalWorkspaceAccess, WorkspaceUnavailable, type SignalReleaseChannel } from "./signal-answer.js";
import { apiWorkflowDefinition, executeApiWorkflow, WorkflowStepError } from "./workflow-http.js";

type Scope = { workspaceId: string; projectId: string };
const apiDefinitionFields = "id,name,definition,enabled,revision,credential_hash IS NOT NULL AS \"hasCredential\"";

export const saveApiWorkflowSchema = z.strictObject({
  workspaceId: z.uuid(),
  projectId: z.uuid(),
  verified_email: z.email().max(254),
  name: z.string().trim().min(1).max(100),
  definition: apiWorkflowDefinition,
  enabled: z.boolean(),
  revision: z.number().int().min(0).max(2147483646),
  credentialHash: z.string().regex(/^[a-f0-9]{64}$/).nullable().optional(),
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
    input.enabled, input.credentialHash ?? null];
  const { rows: [workflow] } = await client.query(input.revision === 0
    ? `INSERT INTO research.api_workflows (workspace_id,project_id,principal_id,release_channel,name,definition,enabled,credential_hash)
       VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8)
       ON CONFLICT (workspace_id,project_id,principal_id,release_channel) DO NOTHING RETURNING ${apiDefinitionFields}`
    : `UPDATE research.api_workflows SET name=$5,definition=$6::jsonb,enabled=$7,
         credential_hash=CASE WHEN $10::boolean THEN $8 ELSE credential_hash END,revision=revision+1
       WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4 AND revision=$9
       RETURNING ${apiDefinitionFields}`,
    input.revision === 0 ? values : [...values, input.revision, input.credentialHash !== undefined]);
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
            AND f.credential_hash IS NOT NULL AND f.revision=r.workflow_revision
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
