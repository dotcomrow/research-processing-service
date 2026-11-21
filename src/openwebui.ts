import { randomUUID } from "node:crypto";
import { FailureCircuit } from "./circuit.js";
import { config } from "./config.js";

type JsonRecord = Record<string, unknown>;

function record(value: unknown): JsonRecord {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonRecord : {};
}

const generationCircuit = new FailureCircuit();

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
    const chatId = await persistChat(token, {
      title: input.title,
      prompt: input.prompt,
      chatUserMessage: input.chatUserMessage,
      answer: text,
      metadata: input.metadata,
      tags: input.tags,
      timeoutMs
    });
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
