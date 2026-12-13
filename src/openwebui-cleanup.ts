type PurgeRequest = {
  baseUrl: string;
  workspaceId: string;
  userId: string;
  token: string;
  signal: AbortSignal;
};

export async function purgeWorkspaceChats(input: PurgeRequest, request = fetch): Promise<void> {
  const url = input.baseUrl.replace(/\/$/, "") + "/api/v1/chats";
  const init = { headers: { authorization: "Bearer " + input.token }, redirect: "error" as const, signal: input.signal };

  async function matchingChatIds(): Promise<string[]> {
    const response = await request(url + "/all", init);
    if (!response.ok || !response.body || !response.headers.get("content-type")?.includes("application/x-ndjson")) {
      throw new Error("OpenWebUI chat export unavailable");
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    const ids: string[] = [];
    let remainder = "";
    function inspect(line: string): void {
      if (!line.trim()) return;
      const chat = JSON.parse(line);
      if (chat.user_id !== input.userId || chat.variables?.workspace_id !== input.workspaceId) return;
      if (typeof chat.id !== "string" || !chat.id) throw new Error("OpenWebUI workspace chat missing ID");
      ids.push(chat.id);
    }

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        const lines = (remainder + decoder.decode(value, { stream: true })).split("\n");
        remainder = lines.pop()!;
        for (const line of lines) inspect(line);
      }
      inspect(remainder + decoder.decode());
      return ids;
    } finally {
      await reader.cancel().catch(() => undefined);
      reader.releaseLock();
    }
  }

  for (const id of await matchingChatIds()) {
    const response = await request(url + "/" + encodeURIComponent(id), { ...init, method: "DELETE" });
    if (response.status === 404) continue;
    if (!response.ok || await response.json() !== true) throw new Error("OpenWebUI workspace chat delete failed");
  }
  if ((await matchingChatIds()).length) throw new Error("OpenWebUI workspace chats remain");
}
