type PurgeRequest = {
  baseUrl: string;
  workspaceId: string;
  userId: string;
  signal: AbortSignal;
};

export async function purgeWorkspaceChats(input: PurgeRequest, request = fetch): Promise<void> {
  const response = await request(new URL("/internal/preview-workspace-chats/purge", input.baseUrl), {
    method: "POST",
    headers: { "content-type": "application/json", accept: "application/json" },
    body: JSON.stringify({ workspace_id: input.workspaceId, user_id: input.userId }),
    redirect: "error",
    signal: input.signal,
  });
  if (!response.ok || (await response.json())?.result !== "purged") {
    throw new Error("OpenWebUI workspace chat cleanup failed");
  }
}
