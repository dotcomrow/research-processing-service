import { randomUUID } from "node:crypto";
import { Kafka } from "kafkajs";
import { config } from "./config.js";

const kafka = new Kafka({
  clientId: "research-processing-service",
  brokers: config.kafkaBrokers,
  ssl: config.KAFKA_SECURITY_PROTOCOL === "SASL_SSL",
  sasl: config.KAFKA_SECURITY_PROTOCOL === "PLAINTEXT" ? undefined
    : config.KAFKA_SASL_MECHANISM === "plain"
      ? { mechanism: "plain", username: config.KAFKA_SASL_USERNAME, password: config.KAFKA_SASL_PASSWORD }
      : config.KAFKA_SASL_MECHANISM === "scram-sha-512"
        ? { mechanism: "scram-sha-512", username: config.KAFKA_SASL_USERNAME, password: config.KAFKA_SASL_PASSWORD }
        : { mechanism: "scram-sha-256", username: config.KAFKA_SASL_USERNAME, password: config.KAFKA_SASL_PASSWORD }
});
export const producer = kafka.producer({ allowAutoTopicCreation: false });
export const consumer = kafka.consumer({ groupId: "research-processing-v1", allowAutoTopicCreation: false });

export type ResearchEvent = {
  event_id: string;
  event_type: string;
  workspace_id: string;
  project_id: string | null;
  actor_principal_id?: string | null;
  correlation_id: string;
  idempotency_key: string;
  payload: Record<string, unknown>;
};

export async function publishEvent(input: {
  topic: string; eventType: string; workspaceId: string; projectId: string;
  correlationId: string; causationId: string; idempotencyKey: string; payload: Record<string, unknown>;
  actorPrincipalId: string;
}): Promise<void> {
  const event = {
    event_id: randomUUID(), event_type: input.eventType, schema_version: "1.1.0", occurred_at: new Date().toISOString(),
    workspace_id: input.workspaceId, project_id: input.projectId, domain_pack_key: "core", domain_pack_version: "1.0.0",
    actor_principal_id: input.actorPrincipalId,
    correlation_id: input.correlationId, causation_id: input.causationId, idempotency_key: input.idempotencyKey,
    producer: "research-processing-service", payload: input.payload
  };
  await producer.send({ topic: input.topic, messages: [{ key: input.workspaceId, value: JSON.stringify(event) }] });
}
