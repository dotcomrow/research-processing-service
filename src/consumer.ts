import type { ResearchEvent } from "./kafka.js";

type MessageHandler = (event: ResearchEvent) => Promise<void>;
type FailureHandler = (event: ResearchEvent, error: unknown) => Promise<void>;
type ErrorLogger = (message: string, error: unknown) => void;

export async function processResearchMessage(
  value: Buffer | null | undefined,
  handler: MessageHandler,
  onFailure: FailureHandler,
  logError: ErrorLogger = console.error
): Promise<void> {
  if (!value) return;
  let event: ResearchEvent;
  try {
    event = JSON.parse(value.toString("utf8")) as ResearchEvent;
  } catch (error) {
    logError("[research-processing-service] invalid Kafka event", error);
    return;
  }

  try {
    await handler(event);
  } catch (error) {
    await onFailure(event, error).catch((recordError) => {
      logError("[research-processing-service] failed to record processing error", recordError);
    });
    logError("[research-processing-service] research message failed", error);
  }
}

export async function withPeriodicHeartbeat<T>(
  operation: () => Promise<T>,
  heartbeat: () => Promise<void>,
  intervalMs = 3_000
): Promise<T> {
  let heartbeatInFlight = false;
  const timer = setInterval(() => {
    if (heartbeatInFlight) return;
    heartbeatInFlight = true;
    void heartbeat().catch(() => undefined).finally(() => { heartbeatInFlight = false; });
  }, intervalMs);
  timer.unref();
  try {
    return await operation();
  } finally {
    clearInterval(timer);
  }
}
