import { readFile } from "node:fs/promises";
import { previewResultPipeline } from "./result-pipeline.js";

async function main(): Promise<void> {
  const [path, ...rest] = process.argv.slice(2);
  if (!path || rest.length) throw new Error("Usage: npm run preview:result-pipeline -- <sample.json>");
  const file = await readFile(path, "utf8");
  const preview = previewResultPipeline(JSON.parse(file));
  process.stdout.write(JSON.stringify(preview, null, 2) + "\n");
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : "Pipeline preview failed");
  process.exitCode = 1;
});
