import pg, { type PoolClient } from "pg";
import { config } from "./config.js";

const { Pool } = pg;
export const pool = new Pool({
  host: config.DB_HOST, port: config.DB_PORT, database: config.DB_NAME,
  user: config.DB_USER, password: config.DB_PASSWORD,
  ssl: config.DB_SSLMODE === "require" ? { rejectUnauthorized: false } : false,
  max: 12, connectionTimeoutMillis: 10_000
});

export async function withWorkspace<T>(workspaceId: string, operation: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query("SELECT set_config('research.workspace_id', $1, true)", [workspaceId]);
    const result = await operation(client);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}
