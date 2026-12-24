import 'dotenv/config';
import { pgPool } from '../apps/api/src/db/pool.js';
import { SheetReadRepo } from '../apps/api/src/repositories/sheet-read.repo.js';
import {
  ES_INDEX_NAME,
  EsHttpClient,
  rowToEsDocument,
} from '../apps/api/src/search/es-client.js';

// Target ~5 MB NDJSON chunks per _bulk call (ES sweet spot for throughput without GC spikes)
const MAX_BULK_BYTES = 5 * 1024 * 1024;
const PG_FETCH_CHUNK = 5_000;

async function main() {
  const readRepo = new SheetReadRepo(pgPool);
  const es = new EsHttpClient();

  const sheets = await readRepo.listSheets();
  if (sheets.length === 0) {
    throw new Error('No sheets found in Postgres. Run `npm run db:seed` first.');
  }

  const sheet = sheets[0];
  const columns = await readRepo.getColumns(sheet.sheetId);
  console.log(
    `Syncing ${sheet.rowCount.toLocaleString()} rows for sheet ${sheet.sheetId} into ES "${ES_INDEX_NAME}"...`
  );

  const start = performance.now();
  let indexed = 0;
  let bulkCalls = 0;
  let ndjsonBuffer = '';
  let bufferBytes = 0;

  const flushBulk = async () => {
    if (bufferBytes === 0) return;
    const res = await es.bulk(ndjsonBuffer);
    if (res.errors) {
      throw new Error(`ES _bulk reported item errors during sync (batch #${bulkCalls + 1})`);
    }
    bulkCalls++;
    ndjsonBuffer = '';
    bufferBytes = 0;
  };

  for (let offset = 0; offset < sheet.rowCount; offset += PG_FETCH_CHUNK) {
    const rows = await readRepo.getViewportRows(sheet.sheetId, offset, PG_FETCH_CHUNK);
    if (rows.length === 0) break;

    for (const row of rows) {
      // _routing=sheet_id ensures all 200k rows of this sheet land on ONE shard
      const actionLine = JSON.stringify({
        index: {
          _index: ES_INDEX_NAME,
          _id: `${row.sheetId}:${row.rowId}`,
          routing: row.sheetId,
        },
      });
      const docLine = JSON.stringify(rowToEsDocument(row, columns));
      const entry = `${actionLine}\n${docLine}\n`;
      const entryBytes = Buffer.byteLength(entry);

      if (bufferBytes + entryBytes >= MAX_BULK_BYTES) {
        await flushBulk();
      }
      ndjsonBuffer += entry;
      bufferBytes += entryBytes;
      indexed++;
    }

    if (indexed % 50_000 === 0 || indexed === sheet.rowCount) {
      console.log(`  Indexed ${indexed.toLocaleString()} / ${sheet.rowCount.toLocaleString()} rows...`);
    }
  }

  await flushBulk();
  await es.refresh(ES_INDEX_NAME);

  const elapsedSec = (performance.now() - start) / 1000;
  const docsPerSec = Math.round(indexed / elapsedSec);

  console.log('');
  console.log('=== Step 3 ES Bulk Sync Results ===');
  console.log(`Sheet ID:     ${sheet.sheetId}`);
  console.log(`Docs Indexed: ${indexed.toLocaleString()}`);
  console.log(`Bulk Batches: ${bulkCalls} (~5 MB each)`);
  console.log(`Duration:     ${elapsedSec.toFixed(2)} s (${docsPerSec.toLocaleString()} docs/sec)`);

  await pgPool.end();
}

main().catch((err) => {
  console.error('ES sync failed:', err);
  process.exit(1);
});
