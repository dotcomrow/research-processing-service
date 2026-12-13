import assert from "node:assert/strict";
import test from "node:test";
import { purgeWorkspaceChats } from "../src/openwebui-cleanup.js";

const input = {
  baseUrl: "http://openwebui-cleanup.example.test",
  userId: "owner",
  workspaceId: "canceled-workspace",
  signal: AbortSignal.timeout(5_000),
};

test("the cleanup worker calls the scoped deletion route without requesting a user token", async () => {
  await purgeWorkspaceChats(input, async (url, init) => {
    assert.equal(String(url), input.baseUrl + "/internal/preview-workspace-chats/purge");
    assert.equal(init?.method, "POST");
    assert.equal(init?.redirect, "error");
    assert.equal(init?.signal, input.signal);
    assert.equal(new Headers(init?.headers).has("authorization"), false);
    assert.deepEqual(JSON.parse(String(init?.body)), { workspace_id: input.workspaceId, user_id: input.userId });
    return Response.json({ result: "purged" });
  });
});

test("the cleanup worker requires explicit purge confirmation", async () => {
  await assert.rejects(purgeWorkspaceChats(input, async () => new Response(null, { status: 503 })), /cleanup failed/);
  await assert.rejects(purgeWorkspaceChats(input, async () => Response.json({ result: "pending" })), /cleanup failed/);
});
