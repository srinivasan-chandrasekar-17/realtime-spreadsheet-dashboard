import 'dotenv/config';
import { Kafka, logLevel, type Producer } from 'kafkajs';
import {
  KAFKA_TOPICS,
  type EnrichBucketMessage,
  type EnrichInteractiveMessage,
  type EnrichViewportMessage,
} from '@rsd/shared';

const DEFAULT_BROKERS = 'localhost:19092';

/**
 * API-side Kafka Producer for dispatching P0 viewport jumps, P1 interactive re-enrichments,
 * and P2 200-bucket bulk enrichment jobs to Redpanda.
 */
export class ApiEnrichProducer {
  private readonly producer: Producer;
  private connected = false;

  constructor() {
    const brokers = (process.env.KAFKA_BROKERS ?? DEFAULT_BROKERS)
      .split(',')
      .map((b) => b.trim())
      .filter(Boolean);

    const kafka = new Kafka({
      clientId: 'rsd-api',
      brokers,
      logLevel: logLevel.WARN,
    });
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
        key: `${m.sheetId}:${m.bucketId}`,
        value: JSON.stringify(m),
      })),
    });
  }
}
