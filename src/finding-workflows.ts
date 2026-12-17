import type { PoolClient } from "pg";
import { z } from "zod";
import { questionTerms } from "./analysis.js";
import { pool, withWorkspace } from "./db.js";
import { publishEvent } from "./kafka.js";
import { lockSignalWorkspaceAccess, WorkspaceUnavailable, type SignalReleaseChannel } from "./signal-answer.js";

const findingWorkflowDefinition = z.strictObject({
  version: z.literal(1),
  steps: z.tuple([
    z.strictObject({
      action: z.literal("search"),
      query: z.enum(["finding.title", "finding.thesis"]),
      limit: z.number().int().min(1).max(12),
    }),
    z.strictObject({
      action: z.literal("investigate"),
      input: z.literal("search.results"),
      recipe: z.strictObject({
        key: z.enum(["generic-landscape", "product-landscape"]),
        version: z.literal("1.0.0"),
      }),
    }),
    z.strictObject({
      action: z.literal("notify"),
      title: z.enum(["finding.title", "investigation.title"]),
      message: z.enum(["investigation.summary", "search.summary"]),
    }),
  ]),
});

const workflow = z.object({
  name: z.string().trim().min(1).max(100),
  definition: findingWorkflowDefinition,
});
export const saveFindingWorkflowInput = workflow.extend({ revision: z.number().int().min(0).max(2147483646) });
export const runFindingWorkflowInput = z.object({ findingId: z.uuid(), revision: z.number().int().min(1).max(2147483647) });
type Definition = z.infer<typeof findingWorkflowDefinition>;
type Scope = { workspaceId: string; projectId: string };

type SearchResult = {
  query: string; investigationQuery: string; evidenceIds: string[]; matchCount: number;
};

type Run = {
  id: string; workspace_id: string; project_id: string; finding_id: string; recipient_email: string;
  status: string; definition: Definition; principal_id: string; title: string; thesis: string | null;
  search_result: SearchResult | null; expired: boolean; dispatch_due: boolean;
};

type SendNotification = (runId: string, recipient: string, title: string, message: string) => Promise<void>;

const columns = "id,name,definition,revision";

export async function loadFindingWorkflows(client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel) {
  const { rows: [saved] } = await client.query<{ id: string; name: string; definition: Definition; revision: number }>(
    `SELECT ${columns} FROM research.finding_workflows
      WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4`,
    [scope.workspaceId, scope.projectId, principal, channel],
  );
  const [findings, history, project] = await Promise.all([
    client.query(
      `SELECT id,title FROM research.findings WHERE workspace_id=$1 AND project_id=$2 AND status<>'archived'
        ORDER BY updated_at DESC,id DESC LIMIT 50`, [scope.workspaceId, scope.projectId],
    ),
    saved ? client.query(
      `SELECT id,status,created_at AS "createdAt",search_result->'matchCount' AS "matchCount",
              search_result->>'query' AS query,search_result->>'investigationQuery' AS "investigationQuery",outcome,error_code AS error
       FROM research.finding_workflow_runs WHERE workflow_id=$1 AND workspace_id=$2 AND project_id=$3 AND release_channel=$4
       ORDER BY created_at DESC,id DESC LIMIT 10`, [saved.id, scope.workspaceId, scope.projectId, channel],
    ) : { rows: [] },
    !saved ? client.query(
      `SELECT settings->'signal_finding_workflow_draft' AS draft FROM research.projects WHERE id=$1 AND workspace_id=$2`,
      [scope.projectId, scope.workspaceId],
    ) : { rows: [] },
  ]);
  const draft = workflow.extend({ findingId: z.uuid().optional() }).safeParse(project.rows[0]?.draft);
  return { findingWorkflow: saved ?? (draft.success ? { name: draft.data.name, definition: draft.data.definition, revision: 0 } : null),
    starterFindingId: draft.success ? draft.data.findingId ?? null : null, findings: findings.rows, findingRuns: history.rows };
}

export async function saveFindingWorkflow(
  client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel,
  input: z.infer<typeof saveFindingWorkflowInput>,
) {
  const args = [scope.workspaceId, scope.projectId, principal, channel, input.name, JSON.stringify(input.definition)];
  const { rows: [saved] } = await client.query(input.revision === 0
    ? `INSERT INTO research.finding_workflows (workspace_id,project_id,principal_id,release_channel,name,definition)
       VALUES ($1,$2,$3,$4,$5,$6::jsonb) ON CONFLICT (workspace_id,project_id,principal_id,release_channel)
       DO NOTHING RETURNING ${columns}`
    : `UPDATE research.finding_workflows SET name=$5,definition=$6::jsonb,revision=revision+1,updated_at=now()
       WHERE workspace_id=$1 AND project_id=$2 AND principal_id=$3 AND release_channel=$4 AND revision=$7 RETURNING ${columns}`,
  input.revision === 0 ? args : [...args, input.revision]);
  return saved;
}

export async function queueFindingWorkflow(
  client: PoolClient, scope: Scope, principal: string, channel: SignalReleaseChannel, requestId: string, recipient: string,
  input: z.infer<typeof runFindingWorkflowInput>,
) {
  const { rows: [saved] } = await client.query<{ id: string; definition: Definition }>(
    `SELECT w.id,w.definition FROM research.finding_workflows w
       JOIN research.findings f ON f.workspace_id=w.workspace_id AND f.project_id=w.project_id AND f.id=$6 AND f.status<>'archived'
      WHERE w.workspace_id=$1 AND w.project_id=$2 AND w.principal_id=$3 AND w.release_channel=$4 AND w.revision=$5
      FOR UPDATE OF w`, [scope.workspaceId, scope.projectId, principal, channel, input.revision, input.findingId],
  );
  if (!saved) return { error: "Save the current workflow and choose an available finding before running it." };
  const { rows: [existing] } = await client.query<{ status: string }>(
    "SELECT status FROM research.finding_workflow_runs WHERE id=$1 AND workflow_id=$2", [requestId, saved.id],
  );
  if (existing) return { runId: requestId, status: existing.status };
  const { rows: [limits] } = await client.query<{ pending: number; recent: number }>(
    `SELECT count(*) FILTER (WHERE status IN ('queued','investigating'))::int AS pending,
            count(*) FILTER (WHERE created_at>now()-interval '1 hour')::int AS recent
     FROM research.finding_workflow_runs WHERE workflow_id=$1
       AND (created_at>now()-interval '1 hour' OR status IN ('queued','investigating'))`,
    [saved.id],
  );
  if (!limits || limits.pending >= 10 || limits.recent >= 60) return { error: "Wait for current runs to finish before starting another." };
  await client.query(
    `INSERT INTO research.finding_workflow_runs
      (id,workflow_id,workspace_id,project_id,finding_id,release_channel,definition,recipient_email)
     VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8)`,
    [requestId, saved.id, scope.workspaceId, scope.projectId, input.findingId, channel, JSON.stringify(saved.definition), recipient],
  );
  return { runId: requestId, status: "queued" };
}

function searchTerms(query: string): string[] {
  return questionTerms(query).map(term => "%" + term + "%");
}

export function refineInvestigationQuery(query: string, bestMatch: string): string {
  const original = questionTerms(query).slice(0, 5);
  const additions = questionTerms(bestMatch).filter(term => !original.includes(term)).slice(0, 3);
  return additions.length ? [...original, ...additions].join(" ").slice(0, 300) : query;
}

async function searchEvidence(client: PoolClient, run: Run, definition: Definition): Promise<SearchResult> {
  const block = definition.steps[0];
  const query = (block.query === "finding.thesis" ? run.thesis : run.title)?.trim().slice(0, 300) ?? "";
  const patterns = searchTerms(query);
  if (query.length < 2 || !patterns.length) return { query, investigationQuery: query, evidenceIds: [], matchCount: 0 };
  const { rows } = await client.query<{ id: string; match_text: string }>(
    `SELECT e.id, left(concat_ws(' ', a.title, e.excerpt), 1000) AS match_text,
         (SELECT count(*) FROM unnest($3::text[]) AS p(pattern)
          WHERE lower(coalesce(e.excerpt,'') || ' ' || coalesce(a.title,'')) LIKE p.pattern) AS match_score
       FROM research.evidence_items e
       JOIN research.artifacts a ON a.id=e.artifact_id AND a.workspace_id=e.workspace_id AND a.project_id=e.project_id
      WHERE e.workspace_id=$1 AND e.project_id=$2 AND a.deleted_at IS NULL
        AND lower(coalesce(e.excerpt,'') || ' ' || coalesce(a.title,'')) LIKE ANY($3::text[])
      ORDER BY match_score DESC,e.created_at DESC,e.id LIMIT $4`,
    [run.workspace_id, run.project_id, patterns, block.limit],
  );
  const evidenceIds = rows.map(item => item.id);
  const investigationQuery = refineInvestigationQuery(query, rows[0]?.match_text ?? "");
  return { query, investigationQuery, evidenceIds, matchCount: evidenceIds.length };
}

async function finish(client: PoolClient, runId: string, status: string, error?: string, outcome?: object) {
  await client.query(
    `UPDATE research.finding_workflow_runs SET status=$2,error_code=$3,outcome=$4::jsonb,finished_at=now() WHERE id=$1`,
    [runId, status, error ?? null, outcome ? JSON.stringify(outcome) : null],
  );
}

async function advanceFindingWorkflow(
  client: PoolClient, run: Run, channel: SignalReleaseChannel, sendNotification: SendNotification,
) {
  const definition = findingWorkflowDefinition.parse(run.definition);
  if (run.status === "queued") {
    const result = await searchEvidence(client, run, definition);
    await client.query(
      `UPDATE research.finding_workflow_runs SET search_result=$2::jsonb,status=$3,
         finished_at=CASE WHEN $3='no_matches' THEN now() ELSE NULL END WHERE id=$1`,
      [run.id, JSON.stringify(result), result.matchCount ? "investigating" : "no_matches"],
    );
    return;
  }
  const { rows: [investigation] } = await client.query<{
    status: string; target_name: string; completed_steps: number; pending_steps: number; collected_artifacts: number;
  }>(
    `SELECT i.status,i.target_name,
        count(s.id) FILTER (WHERE s.status='succeeded')::int AS completed_steps,
        count(s.id) FILTER (WHERE s.status IN ('planned','queued','running'))::int AS pending_steps,
        COALESCE(sum(CASE WHEN s.status='succeeded' AND jsonb_typeof(s.result_summary->'artifacts_created')='number'
          THEN (s.result_summary->>'artifacts_created')::int ELSE 0 END),0)::int AS collected_artifacts
       FROM research.investigations i LEFT JOIN research.investigation_steps s ON s.investigation_id=i.id
      WHERE i.id=$1 AND i.workspace_id=$2 AND i.project_id=$3 AND i.idempotency_key=$4 AND i.target_id=$5
      GROUP BY i.id`,
    [run.id, run.workspace_id, run.project_id, `finding-workflow:${run.id}`, run.finding_id],
  );
  if (!investigation && run.dispatch_due && !run.expired) {
    await publishEvent({
      topic: "research.investigation.commands.v1", eventType: "research.investigation.requested",
      workspaceId: run.workspace_id, projectId: run.project_id, actorPrincipalId: run.principal_id,
      correlationId: run.id, causationId: run.id, idempotencyKey: `finding-workflow:${run.id}`,
      payload: { run_id: run.id, release_channel: channel },
    });
    await client.query("UPDATE research.finding_workflow_runs SET dispatched_at=now() WHERE id=$1", [run.id]);
  }
  if (!investigation || ["planned", "running"].includes(investigation.status) ||
      (investigation.status === "partial" && investigation.pending_steps > 0)) {
    if (run.expired) await finish(client, run.id, "failed", "investigation_timed_out");
    else await client.query("UPDATE research.finding_workflow_runs SET next_check_at=now()+interval '5 seconds' WHERE id=$1", [run.id]);
    return;
  }
  if (investigation.status !== "completed" && investigation.status !== "partial") {
    await finish(client, run.id, "failed", "investigation_" + investigation.status);
    return;
  }
  const count = run.search_result?.matchCount ?? 0;
  const searchSummary = `Project search selected ${count} evidence item${count === 1 ? "" : "s"} for the investigation.`;
  const investigationSummary = `Investigation ${investigation.status === "partial" ? "finished with partial results" : "completed"}. `
    + `${investigation.completed_steps} collection step(s) succeeded and ${investigation.collected_artifacts} artifact(s) were collected.`;
  const notify = definition.steps[2];
  const title = (notify.title === "investigation.title" ? investigation.target_name : run.title).slice(0, 100);
  await sendNotification(run.id, run.recipient_email, title,
    notify.message === "search.summary" ? searchSummary : investigationSummary);
  await finish(client, run.id, investigation.status, undefined,
    { investigationId: run.id, summary: investigationSummary, notification: "queued" });
}

export async function advancePendingFindingWorkflows(channel: SignalReleaseChannel, sendNotification: SendNotification) {
  const { rows } = await pool.query<{ run_id: string; workspace_id: string }>(
    "SELECT * FROM research.pending_finding_workflow_runs($1)", [channel],
  );
  for (const { run_id: id, workspace_id: workspaceId } of rows) {
    try {
      await withWorkspace(workspaceId, async client => {
        const { rows: [owner] } = await client.query<{ principal_id: string }>(
          `SELECT w.principal_id FROM research.finding_workflow_runs r
             JOIN research.finding_workflows w ON w.id=r.workflow_id AND w.workspace_id=r.workspace_id
            WHERE r.id=$1 AND r.workspace_id=$2 AND r.release_channel=$3 AND r.status IN ('queued','investigating')`,
          [id, workspaceId, channel],
        );
        if (!owner) return;
        try {
          await lockSignalWorkspaceAccess(client, channel, workspaceId, owner.principal_id);
        } catch (error) {
          if (!(error instanceof WorkspaceUnavailable)) throw error;
          await client.query(
            `UPDATE research.finding_workflow_runs SET status='cancelled',error_code='workspace_unavailable',finished_at=now()
              WHERE id=$1 AND workspace_id=$2 AND release_channel=$3 AND status IN ('queued','investigating')`,
            [id, workspaceId, channel],
          );
          return;
        }
        const { rows: [run] } = await client.query<Run>(
          `SELECT r.*,w.principal_id,f.title,f.thesis,
                  r.created_at<=now()-interval '30 minutes' AS expired,
                  (r.dispatched_at IS NULL OR r.dispatched_at<=now()-interval '1 minute') AS dispatch_due
             FROM research.finding_workflow_runs r
             JOIN research.finding_workflows w ON w.id=r.workflow_id AND w.workspace_id=r.workspace_id
               AND w.project_id=r.project_id AND w.release_channel=r.release_channel
             JOIN research.findings f ON f.id=r.finding_id AND f.workspace_id=r.workspace_id AND f.project_id=r.project_id
             JOIN research.projects p ON p.id=r.project_id AND p.workspace_id=r.workspace_id
            WHERE r.id=$1 AND r.workspace_id=$2 AND r.release_channel=$3 AND r.status IN ('queued','investigating')
              AND r.next_check_at<=now() AND p.status='active' AND f.status<>'archived'
            FOR UPDATE OF r SKIP LOCKED`, [id, workspaceId, channel],
        );
        if (!run) {
          await client.query(
            `UPDATE research.finding_workflow_runs r SET status='cancelled',finished_at=now(),error_code='source_unavailable'
              WHERE r.id=$1 AND r.workspace_id=$2 AND r.release_channel=$3 AND r.status IN ('queued','investigating')
                AND (NOT EXISTS (SELECT 1 FROM research.projects p WHERE p.id=r.project_id AND p.status='active')
                  OR NOT EXISTS (SELECT 1 FROM research.findings f WHERE f.id=r.finding_id AND f.status<>'archived'))`,
            [id, workspaceId, channel],
          );
          return;
        }
        await advanceFindingWorkflow(client, run, channel, sendNotification);
      });
    } catch (error) {
      console.warn("[signal-finding-workflows] run advance delayed", { channel, runId: id });
      await withWorkspace(workspaceId, client => client.query(
        `UPDATE research.finding_workflow_runs
            SET next_check_at=now()+interval '30 seconds',status=CASE WHEN created_at<=now()-interval '30 minutes' THEN 'failed' ELSE status END,
                error_code=CASE WHEN created_at<=now()-interval '30 minutes' THEN 'workflow_step_failed' ELSE error_code END,
                finished_at=CASE WHEN created_at<=now()-interval '30 minutes' THEN now() ELSE finished_at END
          WHERE id=$1 AND workspace_id=$2 AND release_channel=$3 AND status IN ('queued','investigating')`,
        [id, workspaceId, channel],
      ));
    }
  }
}
