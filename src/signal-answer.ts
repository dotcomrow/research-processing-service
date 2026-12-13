import { createHash } from "node:crypto";
import { Kafka, type Producer } from "kafkajs";
import type { PoolClient } from "pg";
import { z } from "zod";
import { questionTerms } from "./analysis.js";
import { config } from "./config.js";
import { withPeriodicHeartbeat } from "./consumer.js";
import { withWorkspace } from "./db.js";

export type SignalReleaseChannel = "preview" | "production";

function channelConfig(channel: SignalReleaseChannel) {
  const openWebUiHandler = `signal-${channel}-openwebui`;
  return {
    channel,
    answerHandler: `signal-${channel}-answer`,
    requestTopic: `signal.${channel}.answers.requests.v1`,
    responseTopic: `signal.${channel}.answers.responses.v1`,
    openWebUiHandler,
    openWebUiRequests: `signal.${channel}.openwebui.identity.requests.v1`,
    openWebUiResponses: `signal.${channel}.openwebui.identity.responses.v1`,
    caller: `${openWebUiHandler}-identity-caller`,
  };
}
type SignalChannel = ReturnType<typeof channelConfig>;
const uuid = z.uuid().refine((value) => value === value.toLowerCase());
const actor = z.string().regex(/^google:[A-Za-z0-9_-]{1,128}$/);
const requestSchema = z.object({
  spec_version: z.literal("async.request.v1"),
  request_id: z.uuidv4(),
  client_id: actor,
  route: z.object({handler: z.string(), operation: z.literal("ask")}),
  options: z.object({reply_topic: z.string(), expires_at: z.iso.datetime({offset: true})}),
  payload: z.object({workspaceId: uuid, projectId: uuid, question: z.string().trim().min(3).max(8000)}).strict(),
});
const receiptSchema = z.object({
  request_id: z.uuidv4(),
  client_id: actor,
  status: z.enum(["succeeded", "failed"]),
  metadata: z.object({
    handler: z.string(),
    operation: z.enum(["identity.resolve", "answer.generate"]),
    release_channel: z.enum(["preview", "production"]),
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

async function lockWorkspaceAccess(client: PoolClient, scope: SignalChannel, workspaceId: string, principal: string): Promise<void> {
  const key = "billing-preview-" + workspaceId;
  const binding = createHash("sha256").update(JSON.stringify(["preview", workspaceId, principal])).digest("hex");
  await client.query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", [key]);
  const result = await client.query(
    `SELECT 1 FROM research.workspaces w
     JOIN research.workspace_principals wp ON wp.workspace_id = w.id
     WHERE w.id = $1 AND w.status = 'active'
       AND wp.subject_type = 'user' AND wp.subject_id = $4 AND wp.status = 'active'
       AND CASE WHEN $5::boolean THEN
         w.workspace_key = $2 AND w.metadata->>'billing_preview_binding' = $3 AND wp.workspace_role = 'owner'
       ELSE w.workspace_key <> $2 AND NOT (w.metadata ? 'billing_preview_binding') END`,
    [workspaceId, key, binding, principal, scope.channel === "preview"],
  );
  if (result.rowCount !== 1) throw new WorkspaceUnavailable();
}

async function loadWork(client: PoolClient, scope: SignalChannel, requestId: string, principal: string, workspaceId: string): Promise<Work | undefined> {
  const result = await client.query<Work>(
    `SELECT id AS "requestId", asked_by AS principal, workspace_id AS "workspaceId", project_id AS "projectId",
            question_text AS question, filters->>'expires_at' AS "expiresAt", status, openwebui_user_id AS "openWebUiUserId"
       FROM research.research_questions
      WHERE id = $1 AND asked_by = $2 AND workspace_id = $3 AND filters->>'transport' = 'signal-kafka'
        AND filters->>'release_channel' = $4
      FOR UPDATE`, [requestId, principal, workspaceId, scope.channel]);
  return result.rows[0];
}

async function send(producer: Producer, topic: string, id: string, value: object): Promise<void> {
  await producer.send({topic, messages: [{key: id, value: JSON.stringify(value)}]});
}

async function report(scope: SignalChannel, producer: Producer, work: Pick<Work, "requestId" | "principal">,
  status: "running" | "failed" | "succeeded", data: Record<string, unknown> = {}): Promise<void> {
  await send(producer, scope.responseTopic, work.requestId, {
    spec_version: "async.response.v1", request_id: work.requestId, client_id: work.principal, status,
    ...data,
  });
}

async function forward(scope: SignalChannel, producer: Producer, work: Work, operation: "identity.resolve" | "answer.generate",
  payload: Record<string, unknown> = {}): Promise<void> {
  await send(producer, scope.openWebUiRequests, work.requestId, {
    spec_version: "async.request.v1",
    request_id: work.requestId,
    client_id: work.principal,
    route: {handler: scope.openWebUiHandler, operation},
    options: {reply_topic: scope.openWebUiResponses, expires_at: work.expiresAt},
    metadata: {workspace_id: work.workspaceId},
    payload: {release_channel: scope.channel, ...payload},
  });
}

function expired(expiresAt: string): boolean {
  const time = Date.parse(expiresAt);
  return !Number.isFinite(time) || time <= Date.now();
}

async function admit(scope: SignalChannel, producer: Producer, request: z.infer<typeof requestSchema>): Promise<void> {
  const {request_id: requestId, client_id: principal} = request;
  const {workspaceId, projectId, question} = request.payload;
  if (expired(request.options.expires_at)) return;
  try {
    const pending = await withWorkspace(workspaceId, async (client) => {
      await lockWorkspaceAccess(client, scope, workspaceId, principal);
      const project = await client.query("SELECT 1 FROM research.projects WHERE id = $1 AND workspace_id = $2",
        [projectId, workspaceId]);
      if (project.rowCount !== 1) throw new WorkspaceUnavailable();
      await client.query(
        `INSERT INTO research.research_questions (id, workspace_id, project_id, question_text, asked_by, filters)
         VALUES ($1,$2,$3,$4,$5,jsonb_build_object('transport','signal-kafka','expires_at',$6::text,'release_channel',$7::text))
         ON CONFLICT (id) DO NOTHING`, [requestId, workspaceId, projectId, question, principal, request.options.expires_at, scope.channel]);
      const work = await loadWork(client, scope, requestId, principal, workspaceId);
      if (!work || work.projectId !== projectId || work.question !== question) throw new WorkspaceUnavailable();
      return work.status === "queued" ? work : undefined;
    });
    if (pending) {
      await report(scope, producer, pending, "running");
      await forward(scope, producer, pending, "identity.resolve");
    }
  } catch (error) {
    if (!(error instanceof WorkspaceUnavailable)) throw error;
    await report(scope, producer, {requestId, principal}, "failed", {error_payload: {code: "workspace_unavailable"}});
  }
}

type Evidence = {id: string; excerpt: string | null; title: string | null; canonical_url: string | null};

async function generate(scope: SignalChannel, producer: Producer, client: PoolClient, work: Work, userId: string): Promise<void> {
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
  await forward(scope, producer, work, "answer.generate", {
    workspace_id: work.workspaceId, project_id: work.projectId,
    openwebui_user_id: userId, question: work.question,
    prompt: `Answer using only the numbered evidence, with citations such as [1]. If the evidence is insufficient, say so.\n\nQuestion: ${work.question}\n\nEvidence:\n${evidence}`,
    citations,
  });
}

async function receive(scope: SignalChannel, producer: Producer, receipt: z.infer<typeof receiptSchema>): Promise<void> {
  const {request_id: requestId, client_id: principal} = receipt;
  const {workspace_id: workspaceId, operation} = receipt.metadata;
  try {
    // Persist the identity before the generation command can be published, so
    // cancellation knows whose OpenWebUI chats it must purge.
    const work = await withWorkspace(workspaceId, async (client) => {
      await lockWorkspaceAccess(client, scope, workspaceId, principal);
      const saved = await loadWork(client, scope, requestId, principal, workspaceId);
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
          await report(scope, producer, saved, "failed", {error_payload: {code: "openwebui_unavailable"}});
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
      await lockWorkspaceAccess(client, scope, workspaceId, principal);
      if (expired(work.expiresAt)) return;
      if (operation === "identity.resolve") {
        await generate(scope, producer, client, work, work.openWebUiUserId!);
      } else {
        await report(scope, producer, work, "succeeded", {response_payload: receipt.response_payload!.result});
      }
    });
  } catch (error) {
    if (!(error instanceof WorkspaceUnavailable)) throw error;
    await report(scope, producer, {requestId, principal}, "failed", {error_payload: {code: "workspace_unavailable"}});
  }
}

export async function startSignalAnswerWorker(channel: SignalReleaseChannel): Promise<() => Promise<void>> {
  const scope = channelConfig(channel);
  const prefix = `SIGNAL_${channel.toUpperCase()}_KAFKA`;
  const username = process.env[`${prefix}_USERNAME`];
  const password = process.env[`${prefix}_PASSWORD`];
  if (username !== scope.caller || !password) throw new Error(`missing scoped Signal ${channel} Kafka credentials`);
  const kafka = new Kafka({
    clientId: scope.caller, brokers: config.kafkaBrokers, ssl: config.KAFKA_SECURITY_PROTOCOL === "SASL_SSL",
    sasl: {mechanism: "scram-sha-256", username, password},
  });
  const producer = kafka.producer({allowAutoTopicCreation: false});
  const consumer = kafka.consumer({groupId: scope.caller + "-v1", allowAutoTopicCreation: false});
  await producer.connect();
  try {
    await consumer.connect();
    await consumer.subscribe({topics: [scope.requestTopic, scope.openWebUiResponses], fromBeginning: true});
    await consumer.run({
      eachMessage: async ({topic, message, heartbeat}) => {
        let value: unknown;
        try { value = JSON.parse(message.value?.toString() ?? "null"); } catch { return; }
        if (topic === scope.requestTopic) {
          const request = requestSchema.safeParse(value);
          if (request.success && request.data.route.handler === scope.answerHandler &&
              request.data.options.reply_topic === scope.responseTopic) {
            await withPeriodicHeartbeat(() => admit(scope, producer, request.data), heartbeat);
          }
        } else {
          const receipt = receiptSchema.safeParse(value);
          if (receipt.success && receipt.data.metadata.handler === scope.openWebUiHandler &&
              receipt.data.metadata.release_channel === scope.channel) {
            await withPeriodicHeartbeat(() => receive(scope, producer, receipt.data), heartbeat);
          }
        }
      },
    });
  } catch (error) {
    await Promise.allSettled([consumer.disconnect(), producer.disconnect()]);
    throw error;
  }
  return async () => { await Promise.allSettled([consumer.disconnect(), producer.disconnect()]); };
}
