import type { Kafka, Producer } from 'kafkajs';
import {
  KAFKA_TOPICS,
  type DlqMessage,
  type EnrichBucketMessage,
  type EnrichInteractiveMessage,
  type EnrichViewportMessage,
} from '@rsd/shared';

/**
 * Multi-Lane Priority Queue Producer:
 * - P0 (`zi.enrich.p0.viewport`): immediate send for visible rows & scroll-to-110k jumps (<1s SLA)
 * - P1 (`zi.enrich.p1.interactive`): single-row / `depends_on` STALE re-enrich
 * - P2 (`zi.enrich.p2.bulk`): 200 buckets keyed by `${sheetId}:${bucketId}` across 8 partitions
 * - DLQ (`enrich.dlq`): exponential backoff metadata for failed buckets
 */
export class EnrichProducer {
  private readonly producer: Producer;
  private connected = false;

  constructor(kafka: Kafka) {
    this.producer = kafka.producer({
      allowAutoTopicCreation: false,
      idempotent: true,
    });
  }

  async connect(): Promise<void> {
    if (this.connected) return;
    await this.producer.connect();
    this.connected = true;
  }

  async disconnect(): Promise<void> {
    if (!this.connected) return;
    await this.producer.disconnect();
    this.connected = false;
  }

  async enqueueViewportP0(msg: EnrichViewportMessage): Promise<void> {
    await this.connect();
    await this.producer.send({
      topic: KAFKA_TOPICS.ENRICH_P0_VIEWPORT,
      messages: [
        {
          key: `${msg.sheetId}:${msg.startIndex}`,
          value: JSON.stringify(msg),
        },
      ],
    });
  }

  async enqueueInteractiveP1(msg: EnrichInteractiveMessage): Promise<void> {
    await this.connect();
    await this.producer.send({
      topic: KAFKA_TOPICS.ENRICH_P1_INTERACTIVE,
      messages: [
        {
          key: msg.sheetId,
          value: JSON.stringify(msg),
        },
      ],
    });
  }

  async enqueueBulkBucketsP2(messages: EnrichBucketMessage[]): Promise<void> {
    if (messages.length === 0) return;
    await this.connect();
    await this.producer.send({
      topic: KAFKA_TOPICS.ENRICH_P2_BULK,
      messages: messages.map((m) => ({
        // Partition key = sheet_id:bucket_id spreads 200 buckets evenly across 8 partitions
        key: `${m.sheetId}:${m.bucketId}`,
        value: JSON.stringify(m),
      })),
    });
  }

  async sendToDlq(
    sourceTopic: string,
    payload: DlqMessage['payload'],
    reason: string,
    attempt: number
  ): Promise<void> {
    await this.connect();
    const backoffMs = Math.min(60_000, 1_000 * 2 ** Math.min(attempt, 6));
    const dlq: DlqMessage = {
      sourceTopic,
      payload,
      reason,
      attempt,
      failedAt: Date.now(),
      nextRetryAt: Date.now() + backoffMs,
    };
    await this.producer.send({
      topic: KAFKA_TOPICS.ENRICH_DLQ,
      messages: [
        {
          key: payload.sheetId,
          value: JSON.stringify(dlq),
        },
      ],
    });
  }
}
