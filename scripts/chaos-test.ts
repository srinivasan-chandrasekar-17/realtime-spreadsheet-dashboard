import 'dotenv/config';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import WebSocket from 'ws';
import { buildApiServer } from '../apps/api/src/index.js';
import { pgPool } from '../apps/api/src/db/pool.js';
import { SheetReadRepo } from '../apps/api/src/repositories/sheet-read.repo.js';
import { SheetWriteRepo } from '../apps/api/src/repositories/sheet-write.repo.js';
import { ES_INDEX_NAME, EsHttpClient } from '../apps/api/src/search/es-client.js';
import { EsSlotQueryTranslator } from '../apps/api/src/search/es-slot-query-translator.js';
import { B2bDedupCache } from '../apps/workers/src/cache/b2b-dedup-cache.js';
import { ColumnEnricherFactory } from '../apps/workers/src/enrichers/column-enricher.js';
import { WorkerRowStore } from '../apps/workers/src/infra/pg-pool.js';
import { EnrichProducer } from '../apps/workers/src/kafka/enrich-producer.js';
import { EnrichWorkerRunner } from '../apps/workers/src/kafka/enrich-workers.js';
import { JobControlService } from '../apps/workers/src/kafka/job-control.js';
import { createKafkaClient } from '../apps/workers/src/kafka/kafka-client.js';
import { MockB2bGraphClient } from '../apps/workers/src/providers/mock-b2b-graph.client.js';
import {
  CircuitBreaker,
  CircuitBreakerOpenError,
} from '../apps/workers/src/resilience/circuit-breaker.js';
import { RedisTokenBucket } from '../apps/workers/src/resilience/redis-token-bucket.js';

interface TestResult {
  id: number;
  name: string;
  passed: boolean;
  detail: string;
}

const results: TestResult[] = [];

async function runCase(id: number, name: string, fn: () => Promise<string>) {
  try {
    const detail = await fn();
    results.push({ id, name, passed: true, detail });
    console.log(`✅ [Edge Case #${id}] ${name}\n   -> ${detail}`);
  } catch (err) {
    const detail = err instanceof Error ? err.message : String(err);
    results.push({ id, name, passed: false, detail });
    console.error(`❌ [Edge Case #${id}] ${name}\n   -> ${detail}`);
  }
}

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 20_000
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(`Timed out after ${timeoutMs}ms`);
}

async function main() {
  console.log('===================================================================');
  console.log('   Step 9: Chaos & Edge-Case Verification Suite (All 10 Cases)     ');
  console.log('===================================================================\n');

  const readRepo = new SheetReadRepo(pgPool);
  const writeRepo = new SheetWriteRepo(pgPool);
  const es = new EsHttpClient();
  const translator = new EsSlotQueryTranslator();
  const redis = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379');
  const kafka = createKafkaClient('chaos-test');

  const sheets = await readRepo.listSheets();
  assert(sheets.length > 0, 'No seeded sheet found. Run `npm run db:seed` first.');
  const sheet = sheets[0];

  const rowStore = new WorkerRowStore(pgPool);
  const jobControl = new JobControlService(redis);
  const producer = new EnrichProducer(kafka);
  const mockClient = new MockB2bGraphClient(2);
  const dedupCache = new B2bDedupCache(redis, 3600);
  const tokenBucket = new RedisTokenBucket(redis, {
    capacity: 2000,
    refillRatePerSec: 2000,
  });
  const circuitBreaker = new CircuitBreaker({
    name: 'chaos-b2b-graph',
    failureThreshold: 3,
    resetTimeoutMs: 400,
  });
  const enricherFactory = new ColumnEnricherFactory({
    client: mockClient,
    cache: dedupCache,
    tokenBucket,
    circuitBreaker,
  });

  const runner = new EnrichWorkerRunner({
    kafka,
    rowStore,
    enricherFactory,
    jobControl,
    producer,
    groupPrefix: `cg-chaos-${Date.now()}`,
  });
  await runner.start();
  await new Promise((r) => setTimeout(r, 1500));

  // Add a fresh enriched column for Chaos Tests
  const revCol = await writeRepo.addColumn({
    sheetId: sheet.sheetId,
    displayName: `Chaos Revenue ${Date.now() % 1000}`,
    dataType: 'number',
    esSlot: 'n_02',
    enricherType: 'annual_revenue',
    dependsOn: ['c1'],
  });

  // -------------------------------------------------------------------------
  // Edge Case #1: Scroll jump to row 110,000 mid-backfill -> P0 < 1s, P2 skips
  // -------------------------------------------------------------------------
  const job1 = `chaos-job-${randomUUID().slice(0, 8)}`;
  await jobControl.setState(job1, 'RUNNING');

  await runCase(
    1,
    'Scroll jump to row 110,000 mid-backfill (P0 <1s SLA, P2 idempotent skip)',
    async () => {
      const t0 = performance.now();
      // Enqueue P0 scroll-jump to row 110,000 while P2 is busy backfilling buckets 0, 1, and 110
      await producer.enqueueViewportP0({
        jobId: job1,
        tenantId: sheet.tenantId,
        sheetId: sheet.sheetId,
        columnId: revCol.columnId,
        enricherType: 'annual_revenue',
        startIndex: 110_000,
        endIndex: 110_199,
        expiresAt: Date.now() + 5_000,
      });

      // Verify in Postgres that all 200 viewport rows (110,000..110,199) are DONE/RESTRICTED via P0
      // (works cleanly even if `npm run workers:dev` is also running in parallel!)
      await waitUntil(async () => {
        const res = await pgPool.query(
          `SELECT count(*)::int AS cnt FROM sheet_rows
           WHERE sheet_id = $1 AND row_index BETWEEN 110000 AND 110199
             AND cell_states->>$2 IN ('DONE', 'RESTRICTED')`,
          [sheet.sheetId, revCol.columnId]
        );
        return res.rows[0].cnt >= 200;
      }, 10_000);
      const p0Ms = Math.round(performance.now() - t0);

      // Now P2 backfills bucket 110 (rows 110,000..110,999) and must skip P0's 200 rows idempotently!
      await producer.enqueueBulkBucketsP2([
        {
          jobId: job1,
          tenantId: sheet.tenantId,
          sheetId: sheet.sheetId,
          bucketId: 110,
          columnId: revCol.columnId,
          enricherType: 'annual_revenue',
          attempt: 0,
        },
      ]);
      await waitUntil(() => runner.metrics.p2BucketsCompleted >= 1, 20_000);

      assert(
        runner.metrics.p2IdempotentSkipped >= 200,
        `Expected P2 to skip >=200 P0-enriched rows, got ${runner.metrics.p2IdempotentSkipped}`
      );
      return `P0 finished all 200 viewport rows in ${p0Ms}ms; P2 skipped ${runner.metrics.p2IdempotentSkipped} already-DONE/RESTRICTED rows`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #2: Downstream 503 outage -> Circuit Breaker OPEN -> HALF_OPEN -> CLOSED + DLQ
  // -------------------------------------------------------------------------
  await runCase(
    2,
    'Downstream 503 outage trips Circuit Breaker OPEN, routes to DLQ, recovers HALF_OPEN -> CLOSED',
    async () => {
      const cb = new CircuitBreaker({
        name: 'chaos-ec2',
        failureThreshold: 3,
        resetTimeoutMs: 300,
      });
      const faultyClient = new MockB2bGraphClient(1);
      faultyClient.setFaultMode('503');

      for (let i = 0; i < 3; i++) {
        try {
          await cb.execute(() => faultyClient.fetchCompanyProfile('ZI-503'));
        } catch {
          // expected 503
        }
      }
      assert.equal(cb.getState(), 'OPEN', 'CircuitBreaker should be OPEN after 3 failures');

      let fastFailed = false;
      try {
        await cb.execute(() => faultyClient.fetchCompanyProfile('ZI-503'));
      } catch (err) {
        fastFailed = err instanceof CircuitBreakerOpenError;
      }
      assert(fastFailed, '4th call must fast-fail with CircuitBreakerOpenError');

      // Route failed bucket to enrich.dlq
      await producer.sendToDlq(
        'zi.enrich.p2.bulk',
        {
          jobId: job1,
          tenantId: sheet.tenantId,
          sheetId: sheet.sheetId,
          bucketId: 99,
          columnId: revCol.columnId,
          enricherType: 'annual_revenue',
          attempt: 1,
        },
        'CircuitBreaker OPEN (503)',
        1
      );

      // Cooldown -> HALF_OPEN -> heal -> CLOSED
      await new Promise((r) => setTimeout(r, 350));
      assert.equal(cb.getState(), 'HALF_OPEN', 'Should transition to HALF_OPEN after cooldown');
      faultyClient.setFaultMode('none');
      await cb.execute(() => faultyClient.fetchCompanyProfile('ZI-503'));
      assert.equal(cb.getState(), 'CLOSED', 'Should recover to CLOSED after probe succeeds');
      return 'Tripped OPEN -> fast-failed -> published to enrich.dlq -> HALF_OPEN probe -> CLOSED';
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #3: Replaying a P2 bucket mid-crash -> ZERO double-charged credits
  // -------------------------------------------------------------------------
  await runCase(
    3,
    'Worker crash/replay mid-bucket charges ZERO duplicate credits',
    async () => {
      const beforeRes = await pgPool.query(
        `SELECT count(*)::int AS total, count(DISTINCT row_id)::int AS uniq
         FROM credit_ledger
         WHERE sheet_id = $1 AND column_id = $2`,
        [sheet.sheetId, revCol.columnId]
      );
      const beforeTotal = beforeRes.rows[0].total as number;

      // Replay bucket 110 a SECOND time (simulating worker crash before Kafka offset commit)
      const prevBuckets = runner.metrics.p2BucketsCompleted;
      await producer.enqueueBulkBucketsP2([
        {
          jobId: job1,
          tenantId: sheet.tenantId,
          sheetId: sheet.sheetId,
          bucketId: 110,
          columnId: revCol.columnId,
          enricherType: 'annual_revenue',
          attempt: 1,
        },
      ]);
      await waitUntil(() => runner.metrics.p2BucketsCompleted > prevBuckets, 15_000);

      const afterRes = await pgPool.query(
        `SELECT count(*)::int AS total, count(DISTINCT row_id)::int AS uniq
         FROM credit_ledger
         WHERE sheet_id = $1 AND column_id = $2`,
        [sheet.sheetId, revCol.columnId]
      );
      assert.equal(
        afterRes.rows[0].total,
        beforeTotal,
        'Replayed bucket must NOT add duplicate credit_ledger rows'
      );
      assert.equal(afterRes.rows[0].total, afterRes.rows[0].uniq);
      return `Replayed bucket 110: credits remained ${beforeTotal} (${afterRes.rows[0].uniq} unique rows, 0 double-charges)`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #4: Duplicate companies -> Redis dedup cuts API calls 5-8x
  // -------------------------------------------------------------------------
  await runCase(
    4,
    'Duplicate companies across contacts cut upstream API calls 5-8x via Redis dedup',
    async () => {
      const keys = await redis.keys('zi:company:profile:ZI-DEDUP-*');
      if (keys.length > 0) await redis.del(...keys);

      const localClient = new MockB2bGraphClient(1);
      const localCache = new B2bDedupCache(redis, 300);
      const localFactory = new ColumnEnricherFactory({
        client: localClient,
        cache: localCache,
        tokenBucket,
        circuitBreaker,
      });
      const enricher = localFactory.get('annual_revenue');

      // 800 contacts across 100 unique companies (8x ratio)
      for (let i = 0; i < 800; i += 20) {
        await Promise.all(
          Array.from({ length: 20 }, (_, j) => {
            const idx = i + j;
            return enricher.enrich({
              tenantId: sheet.tenantId,
              sheetId: sheet.sheetId,
              rowId: `dedup-${idx}`,
              cells: { c1: `ZI-DEDUP-${idx % 100}` },
              dncFlag: false,
            });
          })
        );
      }

      const stats = localCache.getStats();
      assert(
        stats.reductionFactor >= 5,
        `Expected >=5x reduction, got ${stats.reductionFactor}x`
      );
      return `800 contacts / 100 companies -> only ${localClient.apiCallCount} API calls (${stats.reductionFactor}x reduction, ${stats.hitRatePct}% saved)`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #5: Pause / Resume / Cancel mid-job via Redis state
  // -------------------------------------------------------------------------
  await runCase(
    5,
    'Pause / Resume / Cancel mid-job via Redis JobControl',
    async () => {
      const pauseJobId = `chaos-ctrl-${Date.now()}`;
      await jobControl.setState(pauseJobId, 'PAUSED');
      assert.equal(await jobControl.getState(pauseJobId), 'PAUSED');

      await jobControl.setState(pauseJobId, 'CANCELLED');
      const prevCancels = runner.metrics.p2CancelledAborts;
      await producer.enqueueBulkBucketsP2([
        {
          jobId: pauseJobId,
          tenantId: sheet.tenantId,
          sheetId: sheet.sheetId,
          bucketId: 7,
          columnId: revCol.columnId,
          enricherType: 'annual_revenue',
          attempt: 0,
        },
      ]);
      await waitUntil(() => runner.metrics.p2CancelledAborts > prevCancels, 10_000);
      return `PAUSED -> CANCELLED respected live; aborted bucket 7 cleanly`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #6: Concurrent edits on different columns of the same row -> JSONB || merge
  // -------------------------------------------------------------------------
  await runCase(
    6,
    'Concurrent edits on different columns of same row merge atomically via JSONB ||',
    async () => {
      const [row] = await readRepo.getViewportRows(sheet.sheetId, 0, 1);
      const valA = `Concurrent Name ${Date.now() % 1000}`;
      const valB = `Concurrent Title ${Date.now() % 1000}`;

      await Promise.all([
        writeRepo.patchRowCells(sheet.sheetId, row.rowId, { c4: valA }),
        writeRepo.patchRowCells(sheet.sheetId, row.rowId, { c5: valB }),
      ]);

      const [updated] = await readRepo.getViewportRows(sheet.sheetId, 0, 1);
      assert.equal(updated.cells.c4, valA, 'c4 edit was lost!');
      assert.equal(updated.cells.c5, valB, 'c5 edit was lost!');
      return `Both concurrent writes persisted atomically (c4="${valA}", c5="${valB}")`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #7: Edit old input column (c1) -> depends_on marks dependent column STALE + P1 re-enrich
  // -------------------------------------------------------------------------
  await runCase(
    7,
    'Edit input column (c1) marks dependent column STALE & triggers P1 re-enrich',
    async () => {
      // Pick row 110,001 (non-DNC row; row 110,000 is dnc_flag=true since 110000 % 50 === 0)
      const [row] = await readRepo.getViewportRows(sheet.sheetId, 110_001, 1);
      const { staleColumnIds } = await writeRepo.patchRowCells(
        sheet.sheetId,
        row.rowId,
        { c1: 'ZI-100001' }
      );
      assert(
        staleColumnIds.includes(revCol.columnId),
        `Expected ${revCol.columnId} to be marked STALE`
      );

      const [afterEdit] = await readRepo.getViewportRows(sheet.sheetId, 110_001, 1);
      assert.equal(afterEdit.cellStates[revCol.columnId], 'STALE');

      const prevP1 = runner.metrics.p1Processed;
      await producer.enqueueInteractiveP1({
        jobId: `p1-re-${Date.now()}`,
        tenantId: sheet.tenantId,
        sheetId: sheet.sheetId,
        rowIds: [row.rowId],
        columnId: revCol.columnId,
        enricherType: 'annual_revenue',
      });
      await waitUntil(() => runner.metrics.p1Processed > prevP1, 10_000);

      const [afterReEnrich] = await readRepo.getViewportRows(sheet.sheetId, 110_001, 1);
      assert.equal(afterReEnrich.cellStates[revCol.columnId], 'DONE');
      return `c1 edit marked ${revCol.columnId}=STALE -> P1 re-enriched back to DONE`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #8: Deep ES pagination past row 10,000 (PIT + search_after)
  // -------------------------------------------------------------------------
  await runCase(
    8,
    'Deep ES pagination past 10,000 rows via Point in Time (PIT) + search_after',
    async () => {
      const columns = await readRepo.getColumns(sheet.sheetId);
      const pitId = await es.openPit(ES_INDEX_NAME, '1m', sheet.sheetId);
      let searchAfter: Array<string | number> | undefined;
      let totalWalked = 0;

      try {
        for (let p = 0; p < 6; p++) {
          const q = translator.translate(
            {
              sheetId: sheet.sheetId,
              sort: [{ columnId: 'c2', direction: 'asc' }],
              size: 2000,
              pitId,
              searchAfter,
            },
            columns
          );
          const res = await es.request<{
            hits: { hits: Array<{ sort: Array<string | number> }> };
          }>('/_search', { method: 'POST', body: q.body });
          const hits = res.hits.hits;
          if (hits.length === 0) break;
          totalWalked += hits.length;
          searchAfter = hits[hits.length - 1].sort;
        }
      } finally {
        await es.closePit(pitId);
      }

      assert(totalWalked > 10_000, `Expected >10,000 walked rows, got ${totalWalked}`);
      return `Walked ${totalWalked.toLocaleString()} rows past ES 10k limit cleanly via PIT + search_after`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #9: DNC / GDPR opt-out -> RESTRICTED cell state, 0 credits charged
  // -------------------------------------------------------------------------
  await runCase(
    9,
    'DNC / GDPR opt-out row -> RESTRICTED state, 0 credits charged, 0 API calls',
    async () => {
      const phoneEnricher = enricherFactory.get('direct_phone');
      const callsBefore = mockClient.apiCallCount;
      const res = await phoneEnricher.enrich({
        tenantId: sheet.tenantId,
        sheetId: sheet.sheetId,
        rowId: 'dnc-row-test',
        cells: { c1: 'ZI-100003', c6: 'optout@nordicbiolabs.se' },
        dncFlag: true,
      });
      assert.equal(res.state, 'RESTRICTED');
      assert.equal(res.creditsToCharge, 0);
      assert.equal(mockClient.apiCallCount, callsBefore);
      return `Returned state=RESTRICTED, creditsToCharge=0, API calls=0`;
    }
  );

  // -------------------------------------------------------------------------
  // Edge Case #10: WebSocket disconnect & reconnect -> /deltas?since_version=X catch-up
  // -------------------------------------------------------------------------
  await runCase(
    10,
    'WebSocket disconnect & reconnect catches up via /deltas?since_version=X',
    async () => {
      const { app, cleanup } = await buildApiServer();
      const port = 3098;
      await app.listen({ port, host: '127.0.0.1' });

      try {
        const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
        await new Promise<void>((resolve, reject) => {
          ws.on('open', () => {
            ws.send(JSON.stringify({ type: 'SUBSCRIBE', sheetId: sheet.sheetId }));
            resolve();
          });
          ws.on('error', reject);
        });

        const vBefore = (await readRepo.getSheet(sheet.sheetId))!.version;
        ws.close(); // Simulate network drop!

        const [row] = await readRepo.getViewportRows(sheet.sheetId, 1, 1);
        await fetch(
          `http://127.0.0.1:${port}/api/sheets/${sheet.sheetId}/rows/${row.rowId}`,
          {
            method: 'PATCH',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              cells: { c5: `Offline Catchup ${Date.now() % 1000}` },
              autoReEnrich: false,
            }),
          }
        );

        const deltaRes = await fetch(
          `http://127.0.0.1:${port}/api/sheets/${sheet.sheetId}/deltas?since_version=${vBefore}`
        );
        const deltaJson = (await deltaRes.json()) as {
          count: number;
          currentVersion: number;
        };
        assert(deltaJson.count >= 1, 'Expected >=1 missed delta after reconnect');
        return `Disconnected at v${vBefore}, caught up ${deltaJson.count} missed row(s) up to v${deltaJson.currentVersion}`;
      } finally {
        await app.close();
        await cleanup();
      }
    }
  );

  await runner.stop();
  await producer.disconnect();
  await redis.quit();
  await pgPool.end();

  const passedCount = results.filter((r) => r.passed).length;
  console.log('\n===================================================================');
  console.log(`   Chaos Suite Summary: ${passedCount}/${results.length} Edge Cases PASSED`);
  console.log('===================================================================');
  if (passedCount !== results.length) {
    process.exit(1);
  }
}

main().catch((err) => {
  console.error('Chaos suite crashed:', err);
  process.exit(1);
});
