import type { PoolClient } from "pg";
import { z } from "zod";
import type { DatasetDefinition, Row, Stage } from "./dataset-workflow.js";
import { readPath } from "./result-pipeline.js";
import type { SignalReleaseChannel } from "./signal-answer.js";
import { callWorkflowService, publicWorkflowEndpoint, WorkflowStepError } from "./workflow-http.js";

type IntegrationRef = NonNullable<Stage["integration"]>;
type Integration = { id: string; name: string; endpoint: string; enabled: boolean; revision: number };

const columns = "id,name,endpoint,enabled,revision";
const endpoint = z.string().trim().max(500).transform((value, context) => {
  try { return publicWorkflowEndpoint(value).href; }
  catch {
    context.addIssue({ code: "custom", message: "Enter a public HTTPS URL without credentials or parameters." });
    return z.NEVER;
  }
}).pipe(z.string().max(500));

export const saveDatasetIntegrationInput = z.object({
  name: z.string().trim().min(1).max(100),
  endpoint,
  enabled: z.boolean(),
  existing: z.strictObject({ id: z.uuid(), revision: z.number().int().positive().max(2147483646) }).optional(),
});

export async function listDatasetIntegrations(client: PoolClient, workspace: string, principal: string, channel: SignalReleaseChannel) {
  const { rows } = await client.query<Integration>(
    `SELECT ${columns} FROM research.dataset_integrations
     WHERE workspace_id=$1 AND principal_id=$2 AND release_channel=$3 ORDER BY name,id LIMIT 100`,
    [workspace, principal, channel],
  );
  return rows;
}

export async function saveDatasetIntegration(
  client: PoolClient, workspace: string, principal: string, channel: SignalReleaseChannel,
  input: z.infer<typeof saveDatasetIntegrationInput>,
) {
  const values = [workspace, principal, channel, input.name, input.endpoint, input.enabled];
  const { rows: [integration] } = await client.query<Integration>(input.existing
    ? `UPDATE research.dataset_integrations SET name=$4,endpoint=$5,enabled=$6,revision=revision+1
       WHERE workspace_id=$1 AND principal_id=$2 AND release_channel=$3 AND id=$7 AND revision=$8 RETURNING ${columns}`
    : `INSERT INTO research.dataset_integrations (workspace_id,principal_id,release_channel,name,endpoint,enabled)
       SELECT $1,$2,$3,$4,$5,$6 WHERE (SELECT count(*) FROM research.dataset_integrations
         WHERE workspace_id=$1 AND principal_id=$2 AND release_channel=$3)<100
       ON CONFLICT (workspace_id,principal_id,release_channel,name) DO NOTHING RETURNING ${columns}`,
    input.existing ? [...values, input.existing.id, input.existing.revision] : values,
  );
  return integration;
}

export async function validDatasetIntegrations(
  client: PoolClient, workspace: string, principal: string, channel: SignalReleaseChannel, definition: DatasetDefinition,
) {
  const refs = definition.stages.flatMap(stage => stage.integration ? [stage.integration] : []);
  if (!refs.length) return true;
  const { rows } = await client.query<Pick<Integration, "id" | "revision">>(
    `SELECT id,revision FROM research.dataset_integrations WHERE workspace_id=$1 AND principal_id=$2 AND release_channel=$3
     AND enabled AND id=ANY($4::uuid[])`,
    [workspace, principal, channel, refs.map(ref => ref.id)],
  );
  const revisions = new Map(rows.map(row => [row.id, row.revision]));
  return refs.every(ref => revisions.get(ref.id) === ref.revision);
}

export async function loadDatasetIntegration(
  client: PoolClient, workspace: string, principal: string, channel: SignalReleaseChannel, ref: IntegrationRef,
) {
  const { rows: [integration] } = await client.query<{ endpoint: string }>(
    `SELECT endpoint FROM research.dataset_integrations WHERE workspace_id=$1 AND principal_id=$2 AND release_channel=$3
     AND id=$4 AND revision=$5 AND enabled`,
    [workspace, principal, channel, ref.id, ref.revision],
  );
  return integration;
}

export function integrationPayload(fields: string[], row: Row) {
  // An explicit null preserves absent metadata, including unknown app ratings and download counts.
  return { record: Object.fromEntries(fields.map(field => [field, readPath(row, field.split(".")) ?? null])) };
}

export async function deliverDatasetRecord(
  endpoint: string, ref: IntegrationRef, row: Row, identity: { runId: string; stageId: string; index: number },
  send = callWorkflowService,
) {
  const key = [identity.runId, identity.stageId, identity.index].join(":");
  const payload = { runId: identity.runId, stageId: identity.stageId, ...integrationPayload(ref.fields, row) };
  const response = await send(publicWorkflowEndpoint(endpoint), payload, key, 128 * 1024);
  if (!response || typeof response !== "object" || Array.isArray(response) || response.accepted !== true) {
    throw new WorkflowStepError("integration_acknowledgement_missing");
  }
}

export type DeliveryCheckpoint = { offset: number; error?: string };

export async function deliverDatasetBatch(
  endpoint: string, ref: IntegrationRef, rows: Row[], offset: number,
  identity: { runId: string; stageId: string }, send = callWorkflowService,
): Promise<DeliveryCheckpoint> {
  // Send sequentially and checkpoint at most four receipts per lease. A crash
  // can replay this window with the same receiver idempotency keys.
  const end = Math.min(offset + 4, rows.length);
  while (offset < end) {
    try {
      await deliverDatasetRecord(endpoint, ref, rows[offset]!, { ...identity, index: offset }, send);
      offset++;
    } catch (error) {
      return { offset, error: error instanceof WorkflowStepError ? error.code : "integration_delivery_failed" };
    }
  }
  return { offset };
}
