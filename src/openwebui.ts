import { randomUUID } from "node:crypto";
import { lookup } from "node:dns/promises";
import { isIP, type LookupFunction } from "node:net";
import { Agent, fetch as undiciFetch } from "undici";
import { FailureCircuit } from "./circuit.js";
import { config } from "./config.js";
import { withWorkspace } from "./db.js";
import { purgeWorkspaceChats } from "./openwebui-cleanup.js";

type JsonRecord = Record<string, unknown>;

function record(value: unknown): JsonRecord {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonRecord : {};
}

const generationCircuit = new FailureCircuit();
const transcriptionCircuit = new FailureCircuit();

function privateAddress(address: string): boolean {
  if (isIP(address) === 4) {
    const [a, b] = address.split(".").map(Number);
    return a === 10 || a === 127 || a === 0 || (a === 169 && b === 254)
      || (a === 172 && b !== undefined && b >= 16 && b <= 31) || (a === 192 && b === 168)
      || (a === 100 && b !== undefined && b >= 64 && b <= 127) || (a === 198 && (b === 18 || b === 19));
  }
  const normalized = address.toLowerCase();
  return normalized === "::1" || normalized === "::" || normalized.startsWith("fc") || normalized.startsWith("fd")
    || normalized.startsWith("fe8") || normalized.startsWith("fe9") || normalized.startsWith("fea")
    || normalized.startsWith("feb") || normalized.startsWith("ff") || normalized.startsWith("::ffff:");
}

async function publicMedia(value: string, timeoutMs: number, maxBytes: number, redirects = 0): Promise<{ bytes: ArrayBuffer; mediaType: string; url: URL }> {
  if (redirects > 3) throw new Error("media redirected too many times");
  const url = new URL(value);
  if (!(url.protocol === "http:" || url.protocol === "https:") || url.username || url.password) throw new Error("media URL must be public HTTP or HTTPS without credentials");
  const addresses = await lookup(url.hostname, { all: true, verbatim: true });
  if (addresses.length === 0 || addresses.some(({ address }) => privateAddress(address))) throw new Error("private, loopback, and link-local media addresses are not allowed");
  const selected = addresses[0]!;
  const pinnedLookup: LookupFunction = (_hostname, options, callback) => options.all
    ? callback(null, [{ address: selected.address, family: selected.family === 6 ? 6 : 4 }])
    : callback(null, selected.address, selected.family === 6 ? 6 : 4);
  const dispatcher = new Agent({ connect: { lookup: pinnedLookup } });
  try {
    const response = await undiciFetch(url, { dispatcher, redirect: "manual", signal: AbortSignal.timeout(timeoutMs) });
    if (response.status >= 300 && response.status < 400) {
      const location = response.headers.get("location");
      if (!location) throw new Error("media redirect omitted location");
      return publicMedia(new URL(location, url).toString(), timeoutMs, maxBytes, redirects + 1);
    }
    if (!response.ok) throw new Error(`media download returned HTTP ${response.status}`);
    const declared = Number(response.headers.get("content-length"));
    if (Number.isFinite(declared) && declared > maxBytes) throw new Error(`media exceeds ${maxBytes} bytes`);
    if (!response.body) return { bytes: new ArrayBuffer(0), mediaType: "application/octet-stream", url };
    const reader = response.body.getReader();
    const chunks: Uint8Array[] = [];
    let total = 0;
    while (true) {
      const { done, value: chunk } = await reader.read();
      if (done) break;
      total += chunk.byteLength;
      if (total > maxBytes) { await reader.cancel(); throw new Error(`media exceeds ${maxBytes} bytes`); }
      chunks.push(chunk);
    }
    const combined = Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)), total);
    return { bytes: combined.buffer.slice(combined.byteOffset, combined.byteOffset + combined.byteLength), mediaType: response.headers.get("content-type")?.split(";", 1)[0] || "application/octet-stream", url };
  } finally {
    await dispatcher.close();
  }
}

async function jsonRequest(url: string, init: RequestInit, timeoutMs = config.OLLAMA_TIMEOUT_MS): Promise<unknown> {
  const response = await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) });
  if (!response.ok) throw new Error(`OpenWebUI ${new URL(url).pathname} returned HTTP ${response.status}: ${(await response.text()).slice(0, 500)}`);
  return response.json();
}

async function userToken(userId: string, timeoutMs: number): Promise<string> {
  const result = record(await jsonRequest(`${config.OPENWEBUI_AUTH_BRIDGE_URL.replace(/\/$/, "")}/internal/token`, {
    method: "POST",
    headers: { "content-type": "application/json", accept: "application/json" },
    body: JSON.stringify({ user_id: userId })
  }, timeoutMs));
  if (typeof result.access_token !== "string" || !result.access_token) throw new Error("OpenWebUI internal token response is missing access_token");
  return result.access_token;
}

function completionText(value: unknown): string | null {
  const response = record(value);
  const choices = Array.isArray(response.choices) ? response.choices : [];
  const message = record(record(choices[0]).message);
  const candidates = [message.content, response.response, record(response.message).content];
  return candidates.find((candidate): candidate is string => typeof candidate === "string" && candidate.trim().length > 0)?.trim() ?? null;
}

async function addChatTag(token: string, chatId: string, name: string, timeoutMs: number): Promise<void> {
  await jsonRequest(`${config.OPENWEBUI_BASE_URL.replace(/\/$/, "")}/api/v1/chats/${encodeURIComponent(chatId)}/tags`, {
    method: "POST",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/json" },
    body: JSON.stringify({ name })
  }, timeoutMs);
}

async function persistChat(token: string, input: {
  title: string;
  prompt: string;
  chatUserMessage?: string;
  answer: string;
  metadata: JsonRecord;
  tags?: string[];
  timeoutMs: number;
}): Promise<string | null> {
  const createdAt = Math.floor(Date.now() / 1000);
  const userMessageId = randomUUID();
  const assistantMessageId = randomUUID();
  const messages = {
    [userMessageId]: { id: userMessageId, parentId: null, childrenIds: [assistantMessageId], role: "user", content: input.chatUserMessage ?? input.prompt, timestamp: createdAt },
    [assistantMessageId]: { id: assistantMessageId, parentId: userMessageId, childrenIds: [], role: "assistant", content: input.answer, model: config.OLLAMA_MODEL, timestamp: createdAt }
  };
  const result = record(await jsonRequest(`${config.OPENWEBUI_BASE_URL.replace(/\/$/, "")}/api/v1/chats/new`, {
    method: "POST",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/json" },
    body: JSON.stringify({
      chat: {
        title: input.title.slice(0, 160),
        models: [config.OLLAMA_MODEL],
        params: {},
        messages: Object.values(messages),
        history: { messages, currentId: assistantMessageId },
        tags: input.tags ?? ["suncoast-research"],
        timestamp: Date.now()
      },
      variables: input.metadata
    })
  }, input.timeoutMs));
  const chatId = typeof result.id === "string" ? result.id : null;
  if (!chatId) return null;
  for (const tag of input.tags ?? ["suncoast-research"]) {
    try {
      await addChatTag(token, chatId, tag, input.timeoutMs);
    } catch (error) {
      console.warn("[research-processing-service] unable to index OpenWebUI chat tag", tag,
        error instanceof Error ? error.message : error);
    }
  }
  return chatId;
}

export async function generateForUser(input: {
  openWebUiUserId: string | null;
  title: string;
  prompt: string;
  chatUserMessage?: string;
  metadata: JsonRecord;
  tags?: string[];
  failureScope?: string;
  timeoutMs?: number;
  failureCooldownMs?: number;
}): Promise<{ text: string; chatId: string | null } | null> {
  if (!config.OPENWEBUI_ENABLED || !input.openWebUiUserId) return null;
  const failureScope = input.failureScope ?? "default";
  if (generationCircuit.isOpen(failureScope)) return null;
  const timeoutMs = input.timeoutMs ?? config.OLLAMA_TIMEOUT_MS;
  try {
    const token = await userToken(input.openWebUiUserId, timeoutMs);
    const completion = await jsonRequest(`${config.OPENWEBUI_BASE_URL.replace(/\/$/, "")}/api/chat/completions`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/json" },
      body: JSON.stringify({
        model: config.OLLAMA_MODEL,
        messages: [{ role: "user", content: input.prompt }],
        stream: false,
        metadata: input.metadata
      })
    }, timeoutMs);
    const text = completionText(completion);
    if (!text) throw new Error("OpenWebUI completion returned no answer text");
    const chat = {
      title: input.title,
      prompt: input.prompt,
      chatUserMessage: input.chatUserMessage,
      answer: text,
      metadata: input.metadata,
      tags: input.tags,
      timeoutMs
    };
    const workspaceId = input.metadata.workspace_id;
    const chatId = typeof workspaceId === "string" ? await withWorkspace(workspaceId, async (client) => {
      await client.query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", ["billing-preview-" + workspaceId]);
      const { rowCount } = await client.query("SELECT 1 FROM research.workspaces WHERE id = $1 AND status = 'active'", [workspaceId]);
      return rowCount === 1 ? persistChat(token, chat) : null;
    }) : await persistChat(token, chat);
    generationCircuit.recordSuccess(failureScope);
    return { text, chatId };
  } catch (error) {
    generationCircuit.recordFailure(
      failureScope,
      input.failureCooldownMs ?? config.OPENWEBUI_FAILURE_COOLDOWN_MS
    );
    console.warn("[research-processing-service] user-scoped OpenWebUI generation unavailable", error instanceof Error ? error.message : error);
    return null;
  }
}

export async function transcribeForUser(input: {
  openWebUiUserId: string | null;
  mediaUrl: string;
  language?: string | null;
  timeoutMs?: number;
  maxBytes?: number;
}): Promise<{ text: string } | null> {
  if (!config.OPENWEBUI_ENABLED || !input.openWebUiUserId) return null;
  const scope = "media-transcription";
  if (transcriptionCircuit.isOpen(scope)) return null;
  const timeoutMs = input.timeoutMs ?? config.OPENWEBUI_TRANSCRIPTION_TIMEOUT_MS;
  const maxBytes = input.maxBytes ?? config.OPENWEBUI_TRANSCRIPTION_MAX_BYTES;
  try {
    const media = await publicMedia(input.mediaUrl, timeoutMs, maxBytes);
    const bytes = media.bytes;
    const mediaType = media.mediaType;
    if (!(mediaType.startsWith("audio/") || mediaType.startsWith("video/"))) throw new Error(`media URL returned unsupported content type ${mediaType}`);
    const fileName = decodeURIComponent(media.url.pathname.split("/").pop() || "recording");
    const form = new FormData();
    form.set("file", new Blob([bytes], { type: mediaType }), fileName);
    if (input.language?.trim()) form.set("language", input.language.trim());
    const token = await userToken(input.openWebUiUserId, timeoutMs);
    const response = await fetch(`${config.OPENWEBUI_BASE_URL.replace(/\/$/, "")}/api/v1/audio/transcriptions`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, accept: "application/json" },
      body: form,
      signal: AbortSignal.timeout(timeoutMs)
    });
    if (!response.ok) throw new Error(`OpenWebUI transcription returned HTTP ${response.status}: ${(await response.text()).slice(0, 500)}`);
    const result = record(await response.json());
    if (typeof result.text !== "string" || !result.text.trim()) throw new Error("OpenWebUI transcription returned no text");
    transcriptionCircuit.recordSuccess(scope);
    return { text: result.text.trim() };
  } catch (error) {
    transcriptionCircuit.recordFailure(scope, config.OPENWEBUI_FAILURE_COOLDOWN_MS);
    console.warn("[research-processing-service] user-scoped OpenWebUI transcription unavailable", error instanceof Error ? error.message : error);
    return null;
  }
}

export async function purgeOpenWebUiWorkspace(workspaceId: string, userIds: string[]): Promise<void> {
  const signal = AbortSignal.timeout(45_000);
  for (const userId of userIds) {
    signal.throwIfAborted();
    const token = await userToken(userId, 5_000);
    await purgeWorkspaceChats({
      baseUrl: config.OPENWEBUI_BASE_URL, workspaceId, userId, token, signal,
    });
  }
}
