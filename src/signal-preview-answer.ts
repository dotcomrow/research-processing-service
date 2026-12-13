import { createHash } from "node:crypto";
import { Kafka, type Producer } from "kafkajs";
import type { PoolClient } from "pg";
import { z } from "zod";
import { questionTerms } from "./analysis.js";
import { config } from "./config.js";
import { withPeriodicHeartbeat } from "./consumer.js";
import { withWorkspace } from "./db.js";

const requestTopic = "signal.preview.answers.requests.v1";
const responseTopic = "signal.preview.answers.responses.v1";
const openWebUiRequests = "signal.preview.openwebui.identity.requests.v1";
const openWebUiResponses = "signal.preview.openwebui.identity.responses.v1";
const caller = "signal-preview-openwebui-identity-caller";
const uuid = z.uuid().refine((value) => value === value.toLowerCase());
const actor = z.string().regex(/^google:[A-Za-z0-9_-]{1,128}$/);
const requestSchema = z.object({
  spec_version: z.literal("async.request.v1"),
  request_id: z.uuidv4(),
  client_id: actor,
  route: z.object({handler: z.literal("signal-preview-answer"), operation: z.literal("ask")}),
  options: z.object({reply_topic: z.literal(responseTopic), expires_at: z.iso.datetime({offset: true})}),
  payload: z.object({workspaceId: uuid, projectId: uuid, question: z.string().trim().min(3).max(8000)}).strict(),
});
const receiptSchema = z.object({
  request_id: z.uuidv4(),
  client_id: actor,
  status: z.enum(["succeeded", "failed"]),
  metadata: z.object({
    handler: z.literal("signal-preview-openwebui"),
    operation: z.enum(["identity.resolve", "answer.generate"]),
    release_channel: z.literal("preview"),
    workspace_id: uuid,
  }),
  response_payload: z.record(z.string(), z.unknown()).optional(),
});
type Work = {
  requestId: string;
  principal: string;
  workspaceId: string;
  projectId: string;
  question: string;
  expiresAt: string;
  status: string;
  openWebUiUserId: string | null;
};

class WorkspaceUnavailable extends Error {}

async function lockOwnedWorkspace(client: PoolClient, workspaceId: string, principal: string): Promise<void> {
  const key = "billing-preview-" + workspaceId;
  const binding = createHash("sha256").update(JSON.stringify(["preview", workspaceId, principal])).digest("hex");
  await client.query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", [key]);
  const result = await client.query(
    `SELECT 1 FROM research.workspaces w
     JOIN research.workspace_principals wp ON wp.workspace_id = w.id
     WHERE w.id = $1 AND w.workspace_key = $2 AND w.status = 'active'
       AND w.metadata->>'billing_preview_binding' = $3
       AND wp.subject_type = 'user' AND wp.subject_id = $4
       AND wp.workspace_role = 'owner' AND wp.status = 'active'`,
    [workspaceId, key, binding, principal],
  );
  if (result.rowCount !== 1) throw new WorkspaceUnavailable();
}

async function loadWork(client: PoolClient, requestId: string, principal: string, workspaceId: string): Promise<Work | undefined> {
  const result = await client.query<Work>(
    `SELECT id AS "requestId", asked_by AS principal, workspace_id AS "workspaceId", project_id AS "projectId",
            question_text AS question, filters->>'expires_at' AS "expiresAt", status, openwebui_user_id AS "openWebUiUserId"
       FROM research.research_questions
      WHERE id = $1 AND asked_by = $2 AND workspace_id = $3 AND filters->>'transport' = 'signal-preview-kafka'
      FOR UPDATE`, [requestId, principal, workspaceId]);
  return result.rows[0];
}

async function send(producer: Producer, topic: string, id: string, value: object): Promise<void> {
  await producer.send({topic, messages: [{key: id, value: JSON.stringify(value)}]});
}

async function report(producer: Producer, work: Pick<Work, "requestId" | "principal">,
  status: "running" | "failed" | "succeeded", data: Record<string, unknown> = {}): Promise<void> {
  await send(producer, responseTopic, work.requestId, {
    spec_version: "async.response.v1", request_id: work.requestId, client_id: work.principal, status,
    ...data,
  });
}

async function forward(producer: Producer, work: Work, operation: "identity.resolve" | "answer.generate",
  payload: Record<string, unknown> = {}): Promise<void> {
  await send(producer, openWebUiRequests, work.requestId, {
    spec_version: "async.request.v1",
    request_id: work.requestId,
    client_id: work.principal,
    route: {handler: "signal-preview-openwebui", operation},
    options: {reply_topic: openWebUiResponses, expires_at: work.expiresAt},
    metadata: {workspace_id: work.workspaceId},
    payload: {release_channel: "preview", ...payload},
  });
}

function expired(expiresAt: string): boolean {
  const time = Date.parse(expiresAt);
  return !Number.isFinite(time) || time <= Date.now();
}

async function admit(producer: Producer, request: z.infer<typeof requestSchema>): Promise<void> {
  const {request_id: requestId, client_id: principal} = request;
  const {workspaceId, projectId, question} = request.payload;
  if (expired(request.options.expires_at)) return;
  try {
    const pending = await withWorkspace(workspaceId, async (client) => {
      await lockOwnedWorkspace(client, workspaceId, principal);
      const project = await client.query("SELECT 1 FROM research.projects WHERE id = $1 AND workspace_id = $2",
        [projectId, workspaceId]);
      if (project.rowCount !== 1) throw new WorkspaceUnavailable();
      await client.query(
        `INSERT INTO research.research_questions (id, workspace_id, project_id, question_text, asked_by, filters)
         VALUES ($1,$2,$3,$4,$5,jsonb_build_object('transport','signal-preview-kafka','expires_at',$6::text))
         ON CONFLICT (id) DO NOTHING`, [requestId, workspaceId, projectId, question, principal, request.options.expires_at]);
      const work = await loadWork(client, requestId, principal, workspaceId);
      if (!work || work.projectId !== projectId || work.question !== question) throw new WorkspaceUnavailable();
      return work.status === "queued" ? work : undefined;
    });
    if (pending) {
      await report(producer, pending, "running");
      await forward(producer, pending, "identity.resolve");
    }
  } catch (error) {
    if (!(error instanceof WorkspaceUnavailable)) throw error;
    await report(producer, {requestId, principal}, "failed", {error_payload: {code: "workspace_unavailable"}});
  }
}

type Evidence = {id: string; excerpt: string | null; title: string | null; canonical_url: string | null};

async function generate(producer: Producer, client: PoolClient, work: Work, userId: string): Promise<void> {
  if (work.openWebUiUserId && work.openWebUiUserId !== userId) throw new WorkspaceUnavailable();
  const terms = questionTerms(work.question).map((term) => `%${term}%`);
  const {rows} = await client.query<Evidence>(
    `SELECT ei.id, ei.excerpt, a.title, a.canonical_url
       FROM research.evidence_items ei JOIN research.artifacts a ON a.id = ei.artifact_id
      WHERE ei.project_id = $1 AND (cardinality($2::text[]) = 0 OR lower(coalesce(ei.excerpt, '')) LIKE ANY($2::text[]))
      ORDER BY ei.created_at DESC, ei.id LIMIT 12`, [work.projectId, terms]);
  const citations = rows.map((item, index) => ({
    ordinal: index + 1,
    evidence_item_id: item.id,
    excerpt: item.excerpt?.slice(0, 1800) ?? null,
    artifact_title: item.title?.slice(0, 200) ?? null,
    canonical_url: item.canonical_url?.slice(0, 2000) ?? null,
    claim_text: null,
  }));
  const evidence = citations.map((item) => `[${item.ordinal}] ${item.artifact_title ?? "Source"}: ${item.excerpt ?? ""}`).join("\n\n");
  await forward(producer, work, "answer.generate", {
    workspace_id: work.workspaceId, project_id: work.projectId,
    openwebui_user_id: userId, question: work.question,
    prompt: `Answer using only the numbered evidence, with citations such as [1]. If the evidence is insufficient, say so.\n\nQuestion: ${work.question}\n\nEvidence:\n${evidence}`,
    citations,
  });
}

async function receive(producer: Producer, receipt: z.infer<typeof receiptSchema>): Promise<void> {
  const {request_id: requestId, client_id: principal} = receipt;
  const {workspace_id: workspaceId, operation} = receipt.metadata;
  try {
    // Persist the identity before the generation command can be published, so
    // cancellation knows whose OpenWebUI chats it must purge.
    const work = await withWorkspace(workspaceId, async (client) => {
      await lockOwnedWorkspace(client, workspaceId, principal);
      const saved = await loadWork(client, requestId, principal, workspaceId);
      if (!saved || expired(saved.expiresAt)) return;
      if (operation === "identity.resolve" && receipt.status === "succeeded" &&
          ["queued", "answering"].includes(saved.status)) {
        const user = uuid.safeParse(receipt.response_payload?.openwebui_user_id);
        if (!user.success) throw new WorkspaceUnavailable();
        const userId = user.data;
        if (saved.openWebUiUserId && saved.openWebUiUserId !== userId) throw new WorkspaceUnavailable();
        await client.query("UPDATE research.research_questions SET status = 'answering', openwebui_user_id = $2 WHERE id = $1",
          [requestId, userId]);
        return {...saved, openWebUiUserId: userId};
      }
      if (receipt.status === "failed") {
        if (saved.status !== "answered") {
          await report(producer, saved, "failed", {error_payload: {code: "openwebui_unavailable"}});
          await client.query("UPDATE research.research_questions SET status = 'failed' WHERE id = $1", [requestId]);
        }
        return;
      }
      const result = receipt.response_payload;
      if (operation !== "answer.generate" || !result || result.openwebui_user_id !== saved.openWebUiUserId ||
          result.workspace_id !== workspaceId || result.project_id !== saved.projectId || !result.result ||
          !["answering", "answered"].includes(saved.status)) return;
      await client.query(
        "UPDATE research.research_questions SET status = 'answered', answered_at = COALESCE(answered_at, now()), openwebui_chat_id = $1 WHERE id = $1",
        [requestId]);
      return saved;
    });
    if (!work) return;
    await withWorkspace(workspaceId, async (client) => {
      await lockOwnedWorkspace(client, workspaceId, principal);
      if (expired(work.expiresAt)) return;
      if (operation === "identity.resolve") {
        await generate(producer, client, work, work.openWebUiUserId!);
      } else {
        await report(producer, work, "succeeded", {response_payload: receipt.response_payload!.result});
      }
    });
  } catch (error) {
    if (!(error instanceof WorkspaceUnavailable)) throw error;
    await report(producer, {requestId, principal}, "failed", {error_payload: {code: "workspace_unavailable"}});
  }
}

export async function startSignalPreviewAnswerWorker(): Promise<() => Promise<void>> {
  const username = process.env.SIGNAL_PREVIEW_KAFKA_USERNAME;
  const password = process.env.SIGNAL_PREVIEW_KAFKA_PASSWORD;
  if (username !== caller || !password) throw new Error("missing scoped Signal preview Kafka credentials");
  const kafka = new Kafka({
    clientId: caller, brokers: config.kafkaBrokers, ssl: config.KAFKA_SECURITY_PROTOCOL === "SASL_SSL",
    sasl: {mechanism: "scram-sha-256", username, password},
  });
  const producer = kafka.producer({allowAutoTopicCreation: false});
  const consumer = kafka.consumer({groupId: caller + "-v1", allowAutoTopicCreation: false});
  await producer.connect();
  try {
    await consumer.connect();
    await consumer.subscribe({topics: [requestTopic, openWebUiResponses], fromBeginning: true});
    await consumer.run({
      eachMessage: async ({topic, message, heartbeat}) => {
        let value: unknown;
        try { value = JSON.parse(message.value?.toString() ?? "null"); } catch { return; }
        if (topic === requestTopic) {
          const request = requestSchema.safeParse(value);
          if (request.success) await withPeriodicHeartbeat(() => admit(producer, request.data), heartbeat);
        } else {
          const receipt = receiptSchema.safeParse(value);
          if (receipt.success) await withPeriodicHeartbeat(() => receive(producer, receipt.data), heartbeat);
        }
      },
    });
  } catch (error) {
    await Promise.allSettled([consumer.disconnect(), producer.disconnect()]);
    throw error;
  }
  return async () => { await Promise.allSettled([consumer.disconnect(), producer.disconnect()]); };
}
