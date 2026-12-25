import type { Consumer, Kafka } from 'kafkajs';
import {
  KAFKA_TOPICS,
  type EnrichBucketMessage,
  type EnrichInteractiveMessage,
  type EnrichViewportMessage,
} from '@rsd/shared';
import type { ColumnEnricherFactory } from '../enrichers/column-enricher.js';
import type { WorkerRowStore } from '../infra/pg-pool.js';
import { DownstreamProviderError } from '../providers/mock-b2b-graph.client.js';
import { CircuitBreakerOpenError } from '../resilience/circuit-breaker.js';
import type { EnrichProducer } from './enrich-producer.js';
import type { JobControlService } from './job-control.js';

export interface WorkerMetrics {
  p0Processed: number;
  p0ExpiredDropped: number;
  p1Processed: number;
  p2Applied: number;
  p2IdempotentSkipped: number;
  p2BucketsCompleted: number;
  p2CancelledAborts: number;
  dlqSent: number;
}

export interface EnrichWorkerDeps {
  kafka: Kafka;
  rowStore: WorkerRowStore;
  enricherFactory: ColumnEnricherFactory;
  jobControl: JobControlService;
  producer: EnrichProducer;
  groupPrefix?: string;
}

/**
 * Runs all 3 isolated Priority Lane consumers:
 * - P0 Fast Lane (`zi.enrich.p0.viewport`): <1s SLA, drops expired scroll jumps
 * - P1 Interactive (`zi.enrich.p1.interactive`): single-row / STALE re-enrich
 * - P2 Bulk (`zi.enrich.p2.bulk`): manual offset commit, 1 bucket at a time, idempotent skip,
 *   Pause/Resume/Cancel checks, and DLQ routing on provider/circuit-breaker failures.
 */
export class EnrichWorkerRunner {
  private readonly p0Consumer: Consumer;
  private readonly p1Consumer: Consumer;
  private readonly p2Consumer: Consumer;
  public readonly metrics: WorkerMetrics = {
    p0Processed: 0,
    p0ExpiredDropped: 0,
    p1Processed: 0,
    p2Applied: 0,
    p2IdempotentSkipped: 0,
    p2BucketsCompleted: 0,
    p2CancelledAborts: 0,
    dlqSent: 0,
  };

  constructor(private readonly deps: EnrichWorkerDeps) {
    const prefix = deps.groupPrefix ?? 'cg-enrich';
    this.p0Consumer = deps.kafka.consumer({
      groupId: `${prefix}-p0-viewport`,
      maxWaitTimeInMs: 50, // Ultra-low poll latency for <1s viewport SLA
    });
    this.p1Consumer = deps.kafka.consumer({
      groupId: `${prefix}-p1-interactive`,
      maxWaitTimeInMs: 100,
    });
    this.p2Consumer = deps.kafka.consumer({
      groupId: `${prefix}-p2-bulk`,
      // Large session/heartbeat headroom for 1,000-row bucket processing without false rebalance
      sessionTimeout: 60_000,
      heartbeatInterval: 5_000,
    });
  }

  async start(): Promise<void> {
    const waitJoined = (consumer: Consumer) =>
      new Promise<void>((resolve) => {
        const remove = consumer.on(consumer.events.GROUP_JOIN, () => {
          remove();
          resolve();
        });
      });

    const p0Joined = waitJoined(this.p0Consumer);
    const p1Joined = waitJoined(this.p1Consumer);
    const p2Joined = waitJoined(this.p2Consumer);

    await Promise.all([
      this.startP0(),
      this.startP1(),
      this.startP2(),
    ]);

    // Wait until Redpanda finishes initial partition assignment for all 3 lanes
    await Promise.all([p0Joined, p1Joined, p2Joined]);
  }

  async stop(): Promise<void> {
    await Promise.all([
      this.p0Consumer.disconnect(),
      this.p1Consumer.disconnect(),
      this.p2Consumer.disconnect(),
    ]);
  }

  private async startP0(): Promise<void> {
    await this.p0Consumer.connect();
    await this.p0Consumer.subscribe({
      topic: KAFKA_TOPICS.ENRICH_P0_VIEWPORT,
      fromBeginning: false,
    });

    await this.p0Consumer.run({
      eachMessage: async ({ message }) => {
        if (!message.value) return;
        const msg = JSON.parse(message.value.toString()) as EnrichViewportMessage;

        // Drop stale scroll jumps if the user already scrolled away
        if (Date.now() > msg.expiresAt) {
          this.metrics.p0ExpiredDropped++;
          return;
        }

        const enricher = this.deps.enricherFactory.get(msg.enricherType);
        const rows = await this.deps.rowStore.getViewportRows(
          msg.sheetId,
          msg.startIndex,
          msg.endIndex
        );

        // Enrich visible 200 rows in bounded parallel chunks of 25, then batch-commit each chunk in 1 TX
        const CONCURRENCY = 25;
        for (let i = 0; i < rows.length; i += CONCURRENCY) {
          const chunk = rows
            .slice(i, i + CONCURRENCY)
            .filter((row) => {
              const s = row.cellStates[msg.columnId];
              return s !== 'DONE' && s !== 'RESTRICTED';
            });
          if (chunk.length === 0) continue;

          const enriched = await Promise.all(
            chunk.map(async (row) => {
              const result = await enricher.enrich({
                tenantId: msg.tenantId,
                sheetId: msg.sheetId,
                rowId: row.rowId,
                cells: row.cells,
                dncFlag: row.dncFlag,
              });
              return {
                jobId: msg.jobId,
                tenantId: msg.tenantId,
                sheetId: msg.sheetId,
                rowId: row.rowId,
                columnId: msg.columnId,
                value: result.value,
                state: result.state,
                creditsToCharge: result.creditsToCharge,
              };
            })
          );

          const { appliedCount } = await this.deps.rowStore.upsertEnrichedBatch(enriched);
          this.metrics.p0Processed += appliedCount;
        }
      },
    });
  }

  private async startP1(): Promise<void> {
    await this.p1Consumer.connect();
    await this.p1Consumer.subscribe({
      topic: KAFKA_TOPICS.ENRICH_P1_INTERACTIVE,
      fromBeginning: false,
    });

    await this.p1Consumer.run({
      eachMessage: async ({ message }) => {
        if (!message.value) return;
        const msg = JSON.parse(message.value.toString()) as EnrichInteractiveMessage;
        const enricher = this.deps.enricherFactory.get(msg.enricherType);
        const rows = await this.deps.rowStore.getRowsByIds(msg.sheetId, msg.rowIds);

        for (const row of rows) {
          const result = await enricher.enrich({
            tenantId: msg.tenantId,
            sheetId: msg.sheetId,
            rowId: row.rowId,
            cells: row.cells,
            dncFlag: row.dncFlag,
          });
          await this.deps.rowStore.upsertEnrichedCell({
            jobId: msg.jobId,
            tenantId: msg.tenantId,
            sheetId: msg.sheetId,
            rowId: row.rowId,
            columnId: msg.columnId,
            value: result.value,
            state: result.state,
            creditsToCharge: result.creditsToCharge,
            forceOverwriteStale: true,
          });
          this.metrics.p1Processed++;
        }
      },
    });
  }

  private async startP2(): Promise<void> {
    await this.p2Consumer.connect();
    await this.p2Consumer.subscribe({
      topic: KAFKA_TOPICS.ENRICH_P2_BULK,
      fromBeginning: false,
    });

    // WHY autoCommit: false + manual commitOffsets after each bucket?
    // If this worker is killed mid-bucket (Edge Case #3), the offset is NOT committed.
    // On restart, Kafka replays the bucket; rows already DONE are skipped idempotently
    // with ZERO double-charged credits!
    await this.p2Consumer.run({
      autoCommit: false,
      partitionsConsumedConcurrently: 1,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        if (!message.value) return;
        const msg = JSON.parse(message.value.toString()) as EnrichBucketMessage;
        const enricher = this.deps.enricherFactory.get(msg.enricherType);

        try {
          const rows = await this.deps.rowStore.getBucketRows(
            msg.sheetId,
            msg.bucketId
          );

          const BATCH = 25;
          for (let i = 0; i < rows.length; i += BATCH) {
            // Check Pause / Cancel state mid-bucket (Edge Case #5)
            const control = await this.deps.jobControl.waitIfPaused(msg.jobId);
            if (control === 'CANCELLED') {
              this.metrics.p2CancelledAborts++;
              break;
            }

            const slice = rows.slice(i, i + BATCH);
            const toEnrich = [];
            for (const row of slice) {
              // Fast-path idempotent skip (Edge Cases #1 & #3):
              // If P0 already enriched this row during a scroll jump, skip without touching provider!
              const existingState = row.cellStates[msg.columnId];
              if (existingState === 'DONE' || existingState === 'RESTRICTED') {
                this.metrics.p2IdempotentSkipped++;
              } else {
                toEnrich.push(row);
              }
            }

            if (toEnrich.length > 0) {
              const enriched = await Promise.all(
                toEnrich.map(async (row) => {
                  const result = await enricher.enrich({
                    tenantId: msg.tenantId,
                    sheetId: msg.sheetId,
                    rowId: row.rowId,
                    cells: row.cells,
                    dncFlag: row.dncFlag,
                  });
                  return {
                    jobId: msg.jobId,
                    tenantId: msg.tenantId,
                    sheetId: msg.sheetId,
                    rowId: row.rowId,
                    columnId: msg.columnId,
                    value: result.value,
                    state: result.state,
                    creditsToCharge: result.creditsToCharge,
                  };
                })
              );

              const { appliedCount, skippedCount } =
                await this.deps.rowStore.upsertEnrichedBatch(enriched);
              this.metrics.p2Applied += appliedCount;
              this.metrics.p2IdempotentSkipped += skippedCount;
            }

            await heartbeat();
          }

          this.metrics.p2BucketsCompleted++;
        } catch (err) {
          // Edge Case #2: Circuit Breaker OPEN or 503/429 provider outage -> route to DLQ with backoff
          const reason =
            err instanceof CircuitBreakerOpenError ||
            err instanceof DownstreamProviderError
              ? err.message
              : `Unexpected error: ${String(err)}`;
          await this.deps.producer.sendToDlq(
            KAFKA_TOPICS.ENRICH_P2_BULK,
            msg,
            reason,
            msg.attempt + 1
          );
          this.metrics.dlqSent++;
        } finally {
          // Commit offset ONLY after the bucket is completely processed (or safely routed to DLQ)
          const nextOffset = String(Number(message.offset) + 1);
          await this.p2Consumer.commitOffsets([
            { topic, partition, offset: nextOffset },
          ]);
        }
      },
    });
  }
}
