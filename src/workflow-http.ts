import { Resolver } from "node:dns/promises";
import { request } from "node:https";
import { BlockList, isIP } from "node:net";
import { checkServerIdentity } from "node:tls";
import { z } from "zod";
import { readPath } from "./result-pipeline.js";

const field = z.string().regex(/^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/);
const pathSegment = z.string().regex(/^(?:[a-zA-Z_][a-zA-Z0-9_-]{0,63}|0|[1-9][0-9]{0,6})$/);
const maxResponseBytes = 32_768;
const maxOutputBytes = 8192;

const restricted = new BlockList();
const specialNetworks: [string, number][] = [
  ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8],
  ["169.254.0.0", 16], ["172.16.0.0", 12], ["192.0.0.0", 24], ["192.0.2.0", 24],
  ["192.88.99.0", 24], ["192.168.0.0", 16], ["198.18.0.0", 15], ["198.51.100.0", 24],
  ["203.0.113.0", 24], ["224.0.0.0", 4], ["240.0.0.0", 4],
];
for (const [subnet, prefix] of specialNetworks) restricted.addSubnet(subnet, prefix, "ipv4");

export class WorkflowStepError extends Error {
  constructor(readonly code: string) { super(code); }
}

export function publicWorkflowEndpoint(value: string): URL {
  let url: URL;
  try { url = new URL(value); }
  catch { throw new WorkflowStepError("invalid_endpoint"); }
  const hostname = url.hostname;
  if (url.protocol !== "https:" || url.port || url.username || url.password || url.hash || url.search ||
      !/^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/i.test(hostname) || isIP(hostname) ||
      /\.(?:localhost|local|internal|test|invalid|example|onion)$/i.test(hostname)) {
    throw new WorkflowStepError("invalid_endpoint");
  }
  return url;
}

export const apiWorkflowDefinition = z.strictObject({
  version: z.literal(1),
  trigger: z.literal("api"),
  inputField: field,
  steps: z.tuple([
    z.strictObject({
      action: z.literal("webhook"),
      endpoint: z.string().trim().max(500).superRefine((value, ctx) => {
        try { publicWorkflowEndpoint(value); }
        catch { ctx.addIssue({ code: "custom", message: "Use a public HTTPS URL without parameters or credentials." }); }
      }),
      requestField: field,
    }),
    z.strictObject({
      action: z.literal("map"),
      responsePath: z.array(pathSegment).min(1).max(8),
      outputField: field,
    }),
  ]),
});

type Json = z.infer<ReturnType<typeof z.json>>;
type JsonObject = Record<string, Json>;
type Call = (endpoint: URL, input: JsonObject, runId: string) => Promise<Json>;

export function selectPublicWorkflowAddress(addresses: string[]): string {
  if (!addresses.length || addresses.some((address) => isIP(address) !== 4 || restricted.check(address, "ipv4"))) {
    throw new WorkflowStepError("destination_not_public");
  }
  return addresses[0]!;
}

export async function callWorkflowService(
  endpoint: URL, input: JsonObject, runId: string, maxRequestBytes = 8192,
): Promise<Json> {
  const resolver = new Resolver({ timeout: 2000, tries: 1 });
  let addresses: string[];
  try { addresses = await resolver.resolve4(endpoint.hostname); }
  catch { throw new WorkflowStepError("destination_unavailable"); }
  const address = selectPublicWorkflowAddress(addresses);
  const body = JSON.stringify(input);
  if (Buffer.byteLength(body) > maxRequestBytes) throw new WorkflowStepError("request_too_large");

  return new Promise((resolve, reject) => {
    // Connect to the checked address and keep certificate verification bound to the configured DNS name.
    const req = request({
      hostname: address, servername: endpoint.hostname, port: 443, path: endpoint.pathname,
      method: "POST", agent: false, rejectUnauthorized: true,
      checkServerIdentity: (_host, cert) => checkServerIdentity(endpoint.hostname, cert),
      signal: AbortSignal.timeout(8000),
      headers: {
        host: endpoint.hostname, "content-type": "application/json", accept: "application/json",
        "content-length": Buffer.byteLength(body), "idempotency-key": runId,
      },
    }, (res) => {
      const type = res.headers["content-type"]?.split(";")[0]?.trim().toLowerCase() ?? "";
      if (!res.statusCode || res.statusCode < 200 || res.statusCode >= 300) {
        res.destroy();
        reject(new WorkflowStepError("remote_http_error"));
        return;
      }
      if (type !== "application/json" && !type.endsWith("+json")) {
        res.destroy();
        reject(new WorkflowStepError("response_is_not_json"));
        return;
      }
      const chunks: Buffer[] = [];
      let bytes = 0;
      res.on("data", (chunk: Buffer) => {
        bytes += chunk.length;
        if (bytes > maxResponseBytes) {
          reject(new WorkflowStepError("response_too_large"));
          res.destroy();
        } else {
          chunks.push(chunk);
        }
      });
      res.on("error", () => reject(new WorkflowStepError("remote_response_interrupted")));
      res.on("end", () => {
        try { resolve(z.json().parse(JSON.parse(Buffer.concat(chunks).toString("utf8")))); }
        catch { reject(new WorkflowStepError("response_is_not_json")); }
      });
    });
    req.on("error", () => reject(new WorkflowStepError("remote_request_failed")));
    req.end(body);
  });
}

export async function executeApiWorkflow(
  definition: unknown, input: JsonObject, runId: string, call: Call = callWorkflowService,
): Promise<JsonObject> {
  const { inputField, steps: [webhook, mapping] } = apiWorkflowDefinition.parse(definition);
  if (!Object.hasOwn(input, inputField)) throw new WorkflowStepError("required_input_missing");
  const response = await call(publicWorkflowEndpoint(webhook.endpoint), { [webhook.requestField]: input[inputField]! }, runId);
  const mapped = readPath(response, mapping.responsePath);
  if (mapped === undefined) throw new WorkflowStepError("response_field_missing");
  const output = { [mapping.outputField]: mapped };
  if (Buffer.byteLength(JSON.stringify(output)) > maxOutputBytes) throw new WorkflowStepError("output_too_large");
  return output;
}
