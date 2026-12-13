import { createHash } from "node:crypto";
import { createServer } from "node:http";
import { z } from "zod";
import { withWorkspace } from "./db.js";

const workspacePath = /^\/v1\/preview-workspaces\/([0-9a-f-]{36})\/purge$/;
const payload = z.strictObject({ principal: z.string().regex(/^google:[A-Za-z0-9_-]{1,128}$/) });

export function startPreviewCleanupServer(purge: (workspaceId: string, principal: string) => Promise<void>) {
  return createServer(async (req, res) => {
    const match = workspacePath.exec(req.url ?? "");
    if (req.method !== "POST" || !match) return void res.writeHead(404).end();
    const id = z.uuid().safeParse(match[1]);
    if (!id.success) return void res.writeHead(400).end();
    let command;
    try {
      let raw = "";
      for await (const part of req.setEncoding("utf8")) {
        raw += part;
        if (raw.length > 2048) return void res.writeHead(413).end();
      }
      command = payload.parse(JSON.parse(raw));
    } catch {
      if (!res.destroyed) res.writeHead(400).end();
      return;
    }

    try {
      const binding = createHash("sha256").update(JSON.stringify(["preview", id.data, command.principal])).digest("hex");
      const { rowCount } = await withWorkspace(id.data, (client) => client.query(
        'SELECT 1 FROM research.workspaces WHERE id = $1 AND workspace_key = $2 AND status = $3 ' +
        "AND metadata->>'billing_preview_binding' = $4",
        [id.data, "billing-preview-" + id.data, "archived", binding],
      ));
      if (rowCount !== 1) return void res.writeHead(409).end();
      await purge(id.data, command.principal);
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ result: "purged" }));
    } catch {
      res.writeHead(503).end();
    }
  }).listen(8081);
}
