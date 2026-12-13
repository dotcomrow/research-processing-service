import { z } from "zod";

const booleanValue = z.string().default("false").transform((value) => value.toLowerCase() === "true");
const schema = z.object({
  PORT: z.coerce.number().int().positive().default(8080),
  DB_HOST: z.string().min(1),
  DB_PORT: z.coerce.number().int().positive().default(5433),
  DB_NAME: z.string().default("research"),
  DB_SSLMODE: z.enum(["disable", "require"]).default("disable"),
  DB_USER: z.string().min(1),
  DB_PASSWORD: z.string(),
  KAFKA_BROKERS: z.string().min(1),
  KAFKA_SECURITY_PROTOCOL: z.enum(["PLAINTEXT", "SASL_PLAINTEXT", "SASL_SSL"]).default("SASL_PLAINTEXT"),
  KAFKA_SASL_MECHANISM: z.enum(["plain", "scram-sha-256", "scram-sha-512"]).default("scram-sha-256"),
  KAFKA_SASL_USERNAME: z.string().default(""),
  KAFKA_SASL_PASSWORD: z.string().default(""),
  OLLAMA_BASE_URL: z.string().url().default("http://ollama.ollama.svc.cluster.local:11434"),
  OLLAMA_MODEL: z.string().default("qwen3:14b"),
  OLLAMA_EMBEDDING_ENABLED: booleanValue,
  OLLAMA_EMBEDDING_MODEL: z.string().default("nomic-embed-text"),
  OLLAMA_TIMEOUT_MS: z.coerce.number().int().positive().default(120000),
  OPENWEBUI_ENABLED: booleanValue,
  OPENWEBUI_BASE_URL: z.string().url().default("http://open-webui.ollama.svc.cluster.local:80"),
  OPENWEBUI_AUTH_BRIDGE_URL: z.string().url().default("http://openwebui-auth-bridge.ollama.svc.cluster.local:8080"),
  OPENWEBUI_CLEANUP_URL: z.string().url().default("http://openwebui-auth-bridge.ollama.svc.cluster.local:8081"),
  OPENWEBUI_ARTIFACT_TIMEOUT_MS: z.coerce.number().int().positive().default(10_000),
  OPENWEBUI_TRANSCRIPTION_TIMEOUT_MS: z.coerce.number().int().positive().default(600_000),
  OPENWEBUI_TRANSCRIPTION_MAX_BYTES: z.coerce.number().int().positive().default(104_857_600),
  OPENWEBUI_FAILURE_COOLDOWN_MS: z.coerce.number().int().positive().default(300_000),
  RESEARCH_RULES_ENABLED: booleanValue,
  RESEARCH_RULES_BASE_URL: z.string().url().default("http://kie-server-auth-proxy.drools.svc.cluster.local:8080/kie-server/services/rest/server"),
  RESEARCH_RULES_CONTAINER_ID: z.string().min(1).default("research-policy"),
  RESEARCH_RULES_SESSION: z.string().min(1).default("research-policy-ksession"),
  RESEARCH_RULES_TIMEOUT_MS: z.coerce.number().int().positive().default(5000)
});
const parsed = schema.parse(process.env);
export const config = { ...parsed, kafkaBrokers: parsed.KAFKA_BROKERS.split(",").map((value) => value.trim()).filter(Boolean) };
