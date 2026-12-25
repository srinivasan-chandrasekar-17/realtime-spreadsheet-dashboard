import 'dotenv/config';
import { DashboardService } from '../apps/api/src/analytics/dashboard.service.js';
import { pgPool } from '../apps/api/src/db/pool.js';
import { SheetReadRepo } from '../apps/api/src/repositories/sheet-read.repo.js';
import { ES_INDEX_NAME, EsHttpClient } from '../apps/api/src/search/es-client.js';
import { CdcConsumer } from '../apps/workers/src/cdc/cdc-consumer.js';
import { OutboxRelay } from '../apps/workers/src/cdc/outbox-relay.js';
import { createRedisClient } from '../apps/workers/src/infra/redis-client.js';
import { createKafkaClient } from '../apps/workers/src/kafka/kafka-client.js';

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 20_000
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for CDC pipeline`);
}

async function main() {
  const readRepo = new SheetReadRepo(pgPool);
  const redis = createRedisClient();
  const es = new EsHttpClient();
  const kafka = createKafkaClient('verify-step6');

  const sheets = await readRepo.listSheets();
  if (sheets.length === 0) {
    throw new Error('No seeded sheet found. Run `npm run db:seed` first.');
  }
  const sheet = sheets[0];

  // Check how many unpublished outbox events are queued (e.g. from Step 5!)
  const pendingRes = await pgPool.query(
    `SELECT count(*)::int AS cnt FROM outbox_events WHERE published = FALSE`
  );
  let pendingCount = pendingRes.rows[0].cnt as number;

  // If outbox is already empty, insert 50 synthetic enrichment outbox events for verification
  if (pendingCount === 0) {
    const sampleRows = await readRepo.getViewportRows(sheet.sheetId, 0, 50);
    const cols = await readRepo.getColumns(sheet.sheetId);
    const revCol = cols.find((c) => c.enricherType === 'annual_revenue');
    const colId = revCol?.columnId ?? 'c10';

    for (const r of sampleRows) {
      await pgPool.query(
        `INSERT INTO outbox_events (sheet_id, row_id, event_type, payload)
         VALUES ($1, $2, 'CELL_ENRICHED', $3::jsonb)`,
        [
          sheet.sheetId,
          r.rowId,
          JSON.stringify({
            sheetId: sheet.sheetId,
            rowId: r.rowId,
            columnId: colId,
            value: 45_000_000,
            state: 'DONE',
            version: r.version + 1,
          }),
        ]
      );
    }
    pendingCount = sampleRows.length;
  }

  console.log(`=== Step 6 Transactional Outbox / CDC -> ES _bulk + 2-Tier Dashboard ===`);
  console.log(`Pending outbox events to relay: ${pendingCount.toLocaleString()}`);

  const cdcConsumer = new CdcConsumer(kafka, pgPool, redis, {
    groupId: `cg-verify6-${Date.now()}`,
  });
  await cdcConsumer.start();
  await new Promise((r) => setTimeout(r, 1500));

  const outboxRelay = new OutboxRelay(pgPool, kafka, 500, 100);
  const t0 = performance.now();

  // Drain all pending outbox events into Redpanda `cdc.sheet_rows`
  let totalRelayed = 0;
  while (true) {
    const n = await outboxRelay.pollOnce();
    if (n === 0) break;
    totalRelayed += n;
  }

  // Wait for CDC Consumer to process all relayed events and flush ES _bulk
  await waitUntil(() => cdcConsumer.eventsProcessed >= totalRelayed, 20_000);
  await cdcConsumer.flushEsBulk();
  await es.refresh(ES_INDEX_NAME);
  const cdcMs = (performance.now() - t0).toFixed(0);

  console.log(
    `1. Outbox -> Redpanda cdc.sheet_rows -> ES _bulk: ${totalRelayed.toLocaleString()} events processed in ${cdcMs} ms (${cdcConsumer.esBulkFlushes} ES _bulk flushes, ${cdcConsumer.esDocsUpdated.toLocaleString()} partial doc updates)`
  );

  // Query our 2-Tier Dashboard Service!
  const dashboard = new DashboardService(redis, es, readRepo);

  const tier1 = await dashboard.getTier1Kpis(sheet.sheetId);
  console.log(
    `2. Tier-1 Live KPIs (Redis O(1)): latency=${tier1.latencyMs} ms | enrichedCells=${tier1.enrichedCells.toLocaleString()} | restricted=${tier1.restrictedCells} | totalRevenue=$${(tier1.totalRevenue / 1e9).toFixed(2)}B`
  );

  const tier2 = await dashboard.getTier2Charts(sheet.sheetId);
  console.log(
    `3. Tier-2 Grouped Charts (ES Aggregations): latency=${tier2.latencyMs} ms (ES took: ${tier2.esTookMs} ms) | ${tier2.byIndustry.length} industries, ${tier2.byCountry.length} countries`
  );
  console.log('   Top 3 Industries:', tier2.byIndustry.slice(0, 3));

  await outboxRelay.stop();
  await cdcConsumer.stop();
  await redis.quit();
  await pgPool.end();
}

main().catch((err) => {
  console.error('Step 6 verification failed:', err);
  process.exit(1);
});
