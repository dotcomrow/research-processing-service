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

// Dataset workflows use the internal server directly, with no retrieval, tools,
// conversation history, paid model fallback, or caller-supplied endpoint.
export async function inferDataset(body:Record<string,unknown>):Promise<unknown>{
  const endpoint=new URL(config.OLLAMA_BASE_URL);
  if(endpoint.hostname!=="ollama.ollama.svc.cluster.local"&&endpoint.hostname!=="ollama.ollama.svc"&&endpoint.hostname!=="ollama"){
    throw new Error("dataset_ai_requires_internal_ollama");
  }
  const signal=AbortSignal.timeout(Math.min(config.OLLAMA_TIMEOUT_MS,180_000));
  let response:Response;
  try{
    response=await fetch(new URL("/api/chat",endpoint),{method:"POST",headers:{"content-type":"application/json"},
      body:JSON.stringify(body),signal,redirect:"error"});
  }catch{
    // Do not propagate a URL, provider response, review input, or credentials.
    throw new Error(signal.aborted?"dataset_ai_timeout":"dataset_ai_transport");
  }
  if(!response.ok)throw new Error(`dataset_ai_http_${response.status}`);
  try{return await response.json();}
  catch{throw new Error(signal.aborted?"dataset_ai_timeout":"dataset_ai_invalid_provider_json");}
}
