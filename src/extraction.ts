import { parseReviewEvidence, reviewProfile } from "./review-evidence.js";

export function parseGeneratedJson(value: string): unknown {
  const trimmed = value.trim().replace(/^```(?:json)?\s*/i, "").replace(/\s*```$/, "").trim();
  return JSON.parse(trimmed) as unknown;
}

export function parseJsonExtraction(text: string, config: Record<string, unknown>, sourceText: string): unknown {
  const value = parseGeneratedJson(text);
  validateGeneratedJson(value, config.json_schema);
  return config.profile === reviewProfile ? parseReviewEvidence(value, sourceText) : value;
}

function object(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

export function validateGeneratedJson(value: unknown, schemaValue: unknown, path = "output"): void {
  const schema = object(schemaValue);
  if (Object.keys(schema).length === 0) return;
  const type = typeof schema.type === "string" ? schema.type : null;
  const matches = type === null
    || (type === "object" && Boolean(value) && typeof value === "object" && !Array.isArray(value))
    || (type === "array" && Array.isArray(value))
    || (type === "string" && typeof value === "string")
    || (type === "number" && typeof value === "number" && Number.isFinite(value))
    || (type === "integer" && typeof value === "number" && Number.isInteger(value))
    || (type === "boolean" && typeof value === "boolean")
    || (type === "null" && value === null);
  if (!matches) throw new Error(`${path} does not match JSON schema type ${type}`);
  if (Array.isArray(schema.required)) {
    const candidate = object(value);
    for (const required of schema.required) if (typeof required === "string" && !(required in candidate)) throw new Error(`${path}.${required} is required`);
  }
  const properties = object(schema.properties);
  const candidate = object(value);
  for (const [key, child] of Object.entries(properties)) if (key in candidate) validateGeneratedJson(candidate[key], child, `${path}.${key}`);
  if (Array.isArray(value) && schema.items) value.forEach((item, index) => validateGeneratedJson(item, schema.items, `${path}[${index}]`));
}
