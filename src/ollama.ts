import { config } from "./config.js";

async function post(path: string, body: Record<string, unknown>): Promise<unknown> {
  const response = await fetch(`${config.OLLAMA_BASE_URL.replace(/\/$/, "")}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(config.OLLAMA_TIMEOUT_MS)
  });
  if (!response.ok) throw new Error(`Ollama ${path} returned HTTP ${response.status}`);
  return response.json();
}

export async function generate(prompt: string): Promise<string | null> {
  if (!config.OLLAMA_ENABLED) return null;
  try {
    const result = await post("/api/generate", { model: config.OLLAMA_MODEL, prompt, stream: false, options: { temperature: 0.1 } }) as { response?: unknown };
    return typeof result.response === "string" && result.response.trim() ? result.response.trim() : null;
  } catch (error) {
    console.warn("[research-processing-service] Ollama generation unavailable", error instanceof Error ? error.message : error);
    return null;
  }
}

export async function embed(input: string): Promise<number[] | null> {
  if (!config.OLLAMA_EMBEDDING_ENABLED) return null;
  try {
    const result = await post("/api/embed", { model: config.OLLAMA_EMBEDDING_MODEL, input }) as { embeddings?: unknown };
    const first = Array.isArray(result.embeddings) ? result.embeddings[0] : null;
    return Array.isArray(first) && first.every((value) => typeof value === "number") ? first as number[] : null;
  } catch (error) {
    console.warn("[research-processing-service] Ollama embedding unavailable", error instanceof Error ? error.message : error);
    return null;
  }
}
