import { z } from "zod";

const stepId = z.string().regex(/^[a-z][a-z0-9_-]{0,39}$/);
const path = z.array(z.string().min(1).max(100)).min(1).max(8);

const reference = z.strictObject({ from: stepId, path });
const value = z.union([
  z.strictObject({ reference }),
  z.strictObject({ literal: z.json() })
]);
const resultField = z.object({ path });
const condition = z.discriminatedUnion("operator", [
  resultField.extend({ operator: z.literal("exists") }).strict(),
  resultField.extend({ operator: z.literal("equals"), value: z.union([z.string(), z.number(), z.boolean(), z.null()]) }).strict(),
  resultField.extend({ operator: z.literal("contains"), value: z.string().trim().min(1).max(500) }).strict(),
  resultField.extend({ operator: z.literal("atLeast"), value: z.number() }).strict()
]);
const definition = z.strictObject({
  version: z.literal(1),
  trigger: z.literal("research.processing.succeeded"),
  when: z.strictObject({ match: z.enum(["all", "any"]), conditions: z.array(condition).max(20) }),
  steps: z.array(z.strictObject({
    id: stepId,
    action: z.enum(["map", "notify", "email", "webhook"]),
    inputs: z.record(z.string().min(1).max(100), value)
  })).min(1).max(10)
}).superRefine((pipeline, context) => {
  const available = new Set(["result"]);
  pipeline.steps.forEach((step, index) => {
    if (available.has(step.id)) {
      context.addIssue({ code: "custom", path: ["steps", index, "id"], message: "Step ID is reserved or already in use" });
    }
    for (const [key, input] of Object.entries(step.inputs)) {
      if ("reference" in input && !available.has(input.reference.from)) {
        context.addIssue({
          code: "custom",
          path: ["steps", index, "inputs", key],
          message: "Inputs must refer to the result or an earlier step"
        });
      }
    }
    available.add(step.id);
  });
});

export const pilotPipelineDefinition = definition.superRefine((pipeline, context) => {
  const end = pipeline.steps.at(-1);
  if (end?.action !== "notify" || pipeline.steps.slice(0, -1).some((step) => step.action !== "map")) {
    context.addIssue({ code: "custom", path: ["steps"], message: "End the pipeline with one notification" });
  }
  if (!end?.inputs.subject || !end.inputs.body) {
    context.addIssue({ code: "custom", path: ["steps"], message: "Provide the notification title and message" });
  }
});

export function previewNotification(pipeline: unknown, result: unknown) {
  const validated = pilotPipelineDefinition.parse(pipeline);
  const preview = previewResultPipeline({ pipeline: validated, result });
  const notification = preview.steps.at(-1);
  if (!notification) return { ...preview, message: null };
  const { subject, body } = notification.inputs;
  if (typeof subject !== "string" || !subject.trim() || typeof body !== "string" || !body.trim()) {
    throw new Error("The selected result must provide a notification title and message.");
  }
  return { ...preview, message: { subject: subject.trim().slice(0, 100), body: body.trim().slice(0, 240) } };
}

type Json = z.infer<ReturnType<typeof z.json>>;
type JsonObject = Record<string, Json>;

export function readPath(root: Json, keys: string[]): Json | undefined {
  let current: Json | undefined = root;
  for (const key of keys) {
    if (current === null || typeof current !== "object" || !Object.hasOwn(current, key)) return undefined;
    if (Array.isArray(current) && !/^(0|[1-9][0-9]*)$/.test(key)) return undefined;
    current = (current as Record<string, Json>)[key];
  }
  return current;
}

function matches(result: JsonObject, filter: z.infer<typeof condition>): boolean {
  const actual = readPath(result, filter.path);
  switch (filter.operator) {
    case "exists":
      return actual !== undefined;
    case "equals":
      return actual === filter.value;
    case "contains": {
      const needle = filter.value.toLowerCase();
      if (Array.isArray(actual)) return actual.some((item) => typeof item === "string" && item.toLowerCase() === needle);
      return typeof actual === "string" && actual.toLowerCase().includes(needle);
    }
    case "atLeast":
      return typeof actual === "number" && actual >= filter.value;
  }
}

const previewRequest = z.strictObject({
  pipeline: definition,
  result: z.record(z.string(), z.json()),
  sampleOutputs: z.record(stepId, z.record(z.string(), z.json())).default({})
});

export function previewResultPipeline(input: unknown) {
  const { pipeline, result, sampleOutputs } = previewRequest.parse(input);
  const simulatedSteps = new Set(pipeline.steps.filter((step) => step.action !== "map").map((step) => step.id));
  for (const stepId of Object.keys(sampleOutputs)) {
    if (!simulatedSteps.has(stepId)) throw new Error(`Sample output has no matching action step: ${stepId}`);
  }

  const checks = pipeline.when.conditions.map((filter) => ({ ...filter, matched: matches(result, filter) }));
  const matched = checks.length === 0 || (pipeline.when.match === "all"
    ? checks.every((check) => check.matched)
    : checks.some((check) => check.matched));
  if (!matched) return { matched, checks, steps: [] };

  const outputs = new Map<string, JsonObject>([["result", result]]);
  const steps = pipeline.steps.map((step) => {
    const inputs = Object.fromEntries(Object.entries(step.inputs).map(([name, binding]) => {
      if ("literal" in binding) return [name, binding.literal];
      const { from, path } = binding.reference;
      const resolved = readPath(outputs.get(from) ?? {}, path);
      if (resolved === undefined) {
        throw new Error(`Step "${step.id}" input "${name}" could not resolve "${from}.${path.join(".")}"`);
      }
      return [name, resolved];
    }));
    const simulated = step.action !== "map";
    const sample = Object.hasOwn(sampleOutputs, step.id) ? sampleOutputs[step.id] : undefined;
    const output = simulated ? (sample ?? {}) : inputs;
    outputs.set(step.id, output);
    return { id: step.id, action: step.action, status: simulated ? "simulated" : "computed", inputs, output };
  });
  return { matched, checks, steps };
}
