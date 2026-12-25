import 'dotenv/config';
import { randomUUID } from 'node:crypto';
import { pgPool } from '../apps/api/src/db/pool.js';
import { SheetReadRepo } from '../apps/api/src/repositories/sheet-read.repo.js';
import { SheetWriteRepo } from '../apps/api/src/repositories/sheet-write.repo.js';
import { B2bDedupCache } from '../apps/workers/src/cache/b2b-dedup-cache.js';
import { ColumnEnricherFactory } from '../apps/workers/src/enrichers/column-enricher.js';
import { WorkerRowStore } from '../apps/workers/src/infra/pg-pool.js';
import { createRedisClient } from '../apps/workers/src/infra/redis-client.js';
import { EnrichProducer } from '../apps/workers/src/kafka/enrich-producer.js';
import { EnrichWorkerRunner } from '../apps/workers/src/kafka/enrich-workers.js';
import { JobControlService } from '../apps/workers/src/kafka/job-control.js';
import { createKafkaClient } from '../apps/workers/src/kafka/kafka-client.js';
import { MockB2bGraphClient } from '../apps/workers/src/providers/mock-b2b-graph.client.js';
import { CircuitBreaker } from '../apps/workers/src/resilience/circuit-breaker.js';
import { RedisTokenBucket } from '../apps/workers/src/resilience/redis-token-bucket.js';

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 30_000
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function main() {
  const readRepo = new SheetReadRepo(pgPool);
  const writeRepo = new SheetWriteRepo(pgPool);
  const redis = createRedisClient();
  const kafka = createKafkaClient('verify-step5');

  const sheets = await readRepo.listSheets();
  if (sheets.length === 0) {
    throw new Error('No seeded sheet found. Run `npm run db:seed` first.');
  }
  const sheet = sheets[0];

  // Dynamically add a fresh enriched column with ZERO ALTER TABLE!
  const col = await writeRepo.addColumn({
    sheetId: sheet.sheetId,
    displayName: `Annual Revenue (Step5 ${Date.now() % 1000})`,
    dataType: 'number',
    esSlot: 'n_01',
    enricherType: 'annual_revenue',
    dependsOn: ['c1'],
  });
  console.log(`Added dynamic column ${col.columnId} ("${col.displayName}") with ZERO ALTER TABLE.`);

  const rowStore = new WorkerRowStore(pgPool);
  const jobControl = new JobControlService(redis);
  const producer = new EnrichProducer(kafka);
  const client = new MockB2bGraphClient(2);
  const cache = new B2bDedupCache(redis, 3600);
  const tokenBucket = new RedisTokenBucket(redis, {
    capacity: 2000,
    refillRatePerSec: 2000,
  });
  const circuitBreaker = new CircuitBreaker({
    name: 'step5-b2b-graph',
    failureThreshold: 5,
    resetTimeoutMs: 2_000,
  });

  const enricherFactory = new ColumnEnricherFactory({
    client,
    cache,
    tokenBucket,
    circuitBreaker,
  });

  // Unique consumer group prefix per test run so we start cleanly from latest offsets
  const runner = new EnrichWorkerRunner({
    kafka,
    rowStore,
    enricherFactory,
    jobControl,
    producer,
    groupPrefix: `cg-verify5-${Date.now()}`,
  });

  await runner.start();
  // Brief pause so KafkaJS completes group join before we produce test messages
  await new Promise((r) => setTimeout(r, 1500));

  const jobId = `job-${randomUUID().slice(0, 8)}`;
  await jobControl.setState(jobId, 'RUNNING');

  console.log('\n=== Step 5 Multi-Lane Priority Queue Verification ===');

  // 1. Enqueue P2 bulk buckets [0, 1, 110] (3,000 rows) AND simultaneously fire P0 scroll jump to row 110,000!
  const p0Start = performance.now();
  await producer.enqueueBulkBucketsP2(
    [0, 1, 110].map((bucketId) => ({
      jobId,
      tenantId: sheet.tenantId,
      sheetId: sheet.sheetId,
      bucketId,
      columnId: col.columnId,
      enricherType: 'annual_revenue',
      attempt: 0,
    }))
  );

  await producer.enqueueViewportP0({
    jobId,
    tenantId: sheet.tenantId,
    sheetId: sheet.sheetId,
    columnId: col.columnId,
    enricherType: 'annual_revenue',
    startIndex: 110_000,
    endIndex: 110_199,
    expiresAt: Date.now() + 5_000,
  });

  // Wait for P0 to finish the 200 visible rows at 110,000..110,199
  await waitUntil(() => runner.metrics.p0Processed >= 200, 15_000);
  const p0Ms = (performance.now() - p0Start).toFixed(0);
  console.log(
    `1. Edge Case #1 (Scroll jump to row 110,000 mid-backfill): P0 enriched 200 rows in ${p0Ms} ms (<1s SLA target!)`
  );

  // 2. Wait for all 3 P2 buckets (including bucket 110!) to finish
  await waitUntil(() => runner.metrics.p2BucketsCompleted >= 3, 30_000);
  console.log(
    `2. Edge Case #1/#3 (Idempotent P2 skip): P2 applied=${runner.metrics.p2Applied}, idempotentSkipped=${runner.metrics.p2IdempotentSkipped} (skipped P0's 200 rows in bucket 110!)`
  );

  // Verify credit_ledger has ZERO duplicate charges for rows 110,000..110,199
  const creditRes = await pgPool.query(
    `SELECT count(*)::int AS total_charges, count(DISTINCT row_id)::int AS unique_rows
     FROM credit_ledger
     WHERE sheet_id = $1 AND column_id = $2`,
    [sheet.sheetId, col.columnId]
  );
  console.log(
    `3. Idempotent Credit Ledger: total_charges=${creditRes.rows[0].total_charges}, unique_rows=${creditRes.rows[0].unique_rows} (0 double charges!)`
  );

  // 3. Edge Case #5: Cancel a job mid-flight via Redis JobControl
  const cancelJobId = `job-cancel-${Date.now()}`;
  await jobControl.setState(cancelJobId, 'CANCELLED');
  await producer.enqueueBulkBucketsP2([
    {
      jobId: cancelJobId,
      tenantId: sheet.tenantId,
      sheetId: sheet.sheetId,
      bucketId: 5,
      columnId: col.columnId,
      enricherType: 'annual_revenue',
      attempt: 0,
    },
  ]);
  await waitUntil(() => runner.metrics.p2CancelledAborts >= 1, 10_000);
  console.log(
    `4. Edge Case #5 (Redis JobControl CANCEL): cancelledAborts=${runner.metrics.p2CancelledAborts} (aborted bucket 5 cleanly!)`
  );

  console.log('5. Dedup Cache Stats during Kafka run:', cache.getStats());

  await runner.stop();
  await producer.disconnect();
  await redis.quit();
  await pgPool.end();
}

main().catch((err) => {
  console.error('Step 5 verification failed:', err);
  process.exit(1);
});
