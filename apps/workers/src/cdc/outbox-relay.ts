import type { Kafka, Producer } from 'kafkajs';
import type { Pool } from 'pg';
import { KAFKA_TOPICS, type CdcRowEvent } from '@rsd/shared';

/**
 * Transactional Outbox Relay:
 * Polls unpublished rows from Postgres `outbox_events` using `FOR UPDATE SKIP LOCKED`
 * (backed by our partial index `idx_outbox_unpublished`) and publishes them to
 * Redpanda topic `cdc.sheet_rows` keyed by `sheet_id`.
 *
 * WHY `FOR UPDATE SKIP LOCKED`?
 * Multiple relay instances can run concurrently without contending or double-publishing
 * the same outbox batch.
 */
export class OutboxRelay {
  private readonly producer: Producer;
  private connected = false;
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  public publishedCount = 0;

  constructor(
    private readonly pool: Pool,
    kafka: Kafka,
    private readonly batchSize = 500,
    private readonly pollIntervalMs = 100
  ) {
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

  async start(): Promise<void> {
    await this.connect();
    if (this.timer) return;
    this.timer = setInterval(() => {
      if (this.running) return;
      this.running = true;
      this.pollOnce()
        .catch((err) => console.error('OutboxRelay poll error:', err))
        .finally(() => {
          this.running = false;
        });
    }, this.pollIntervalMs);
  }

  async stop(): Promise<void> {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    if (this.connected) {
      await this.producer.disconnect();
      this.connected = false;
    }
  }

  /** Polls and publishes one batch of unpublished outbox events; returns count published. */
  async pollOnce(): Promise<number> {
    await this.connect();
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const { rows } = await client.query(
        `SELECT event_id, sheet_id, row_id, event_type, payload, created_at
         FROM outbox_events
         WHERE published = FALSE
         ORDER BY event_id ASC
         LIMIT $1
         FOR UPDATE SKIP LOCKED`,
        [this.batchSize]
      );

      if (rows.length === 0) {
        await client.query('ROLLBACK');
        return 0;
      }

      const events: CdcRowEvent[] = rows.map((r) => ({
        eventId: Number(r.event_id),
        sheetId: String(r.sheet_id),
        rowId: r.row_id ? String(r.row_id) : null,
        eventType: r.event_type,
        payload: r.payload ?? {},
        createdAt: (r.created_at as Date).toISOString(),
      }));

      // Publish to Redpanda cdc.sheet_rows keyed by sheet_id (preserves per-sheet ordering)
      await this.producer.send({
        topic: KAFKA_TOPICS.CDC_SHEET_ROWS,
        messages: events.map((ev) => ({
          key: ev.sheetId,
          value: JSON.stringify(ev),
        })),
      });

      const ids = events.map((e) => e.eventId);
      await client.query(
        `UPDATE outbox_events
         SET published = TRUE
         WHERE event_id = ANY($1::bigint[])`,
        [ids]
      );

      await client.query('COMMIT');
      this.publishedCount += events.length;
      return events.length;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
}
