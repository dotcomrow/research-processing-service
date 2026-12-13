import assert from "node:assert/strict";
import test from "node:test";
import { purgeWorkspaceChats } from "../src/openwebui-cleanup.js";

const input = {
  baseUrl: "http://openwebui.example.test",
  token: "fixture",
  userId: "owner",
  workspaceId: "canceled-workspace",
  signal: AbortSignal.timeout(5_000),
};

function exportChats(chats: unknown[]) {
  return new Response(chats.map(chat => JSON.stringify(chat)).join("\n"), {
    headers: { "Content-Type": "application/x-ndjson" },
  });
}

test("only deletes matching owned chats, including archived chats, and verifies absence", async () => {
  let chats = [
    { id: "active", user_id: "owner", variables: { workspace_id: input.workspaceId } },
    { id: "archived", user_id: "owner", archived: true, variables: { workspace_id: input.workspaceId } },
    { id: "unrelated", user_id: "owner", variables: { workspace_id: "other-workspace" } },
    { id: "other-user", user_id: "other-user", variables: { workspace_id: input.workspaceId } },
  ];
  const request: typeof fetch = async (resource, init) => {
    assert.equal(new Headers(init?.headers).get("Authorization"), "Bearer fixture");
    const path = new URL(String(resource)).pathname;
    if (path.endsWith("/all")) return exportChats(chats);
    assert.equal(init?.method, "DELETE");
    chats = chats.filter(chat => !path.endsWith("/" + chat.id));
    return path.endsWith("/archived") ? new Response(null, { status: 404 }) : Response.json(true);
  };
  await purgeWorkspaceChats(input, request);
  await purgeWorkspaceChats(input, request);
  assert.deepEqual(chats.map(chat => chat.id), ["unrelated", "other-user"]);
});

test("does not confirm cleanup after a failed delete or incomplete export", async () => {
  const chats = [{ id: "active", user_id: "owner", variables: { workspace_id: input.workspaceId } }];
  await assert.rejects(purgeWorkspaceChats(input, async (_resource, init) =>
    init?.method === "DELETE" ? Response.json(false) : exportChats(chats)), /chat delete failed/);
  let deleted = false;
  await assert.rejects(purgeWorkspaceChats(input, async (_resource, init) => {
    if (init?.method === "DELETE") deleted = true;
    return new Response(JSON.stringify(chats[0]) + "\n{", { headers: { "Content-Type": "application/x-ndjson" } });
  }), SyntaxError);
  assert.equal(deleted, false);
});
