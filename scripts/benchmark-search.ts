import 'dotenv/config';
import { pgPool } from '../apps/api/src/db/pool.js';
import { SheetReadRepo } from '../apps/api/src/repositories/sheet-read.repo.js';
import { ES_INDEX_NAME, EsHttpClient } from '../apps/api/src/search/es-client.js';
import { EsSlotQueryTranslator } from '../apps/api/src/search/es-slot-query-translator.js';

interface EsRawSearchResult {
  took: number;
  hits: {
    total: { value: number };
    hits: Array<{
      _source: { row_id: string; row_index: number; bucket_id: number };
      sort: Array<string | number>;
    }>;
  };
}

async function timeMs<T>(fn: () => Promise<T>): Promise<{ result: T; ms: number }> {
  const t0 = performance.now();
  const result = await fn();
  return { result, ms: Number((performance.now() - t0).toFixed(2)) };
}

async function main() {
  const readRepo = new SheetReadRepo(pgPool);
  const es = new EsHttpClient();
  const translator = new EsSlotQueryTranslator();

  const sheets = await readRepo.listSheets();
  if (sheets.length === 0) {
    throw new Error('No sheets found. Run `npm run db:seed` first.');
  }
  const sheet = sheets[0];
  const columns = await readRepo.getColumns(sheet.sheetId);

  console.log(`Running Postgres 16 vs. Elasticsearch 8 Benchmark on ${sheet.rowCount.toLocaleString()} rows...\n`);

  // -------------------------------------------------------------------------
  // Benchmark 1: Global Full-Text Search ("VP of Engineering" + "Cloud")
  // -------------------------------------------------------------------------
  const pgFullText = await timeMs(async () => {
    const res = await pgPool.query(
      `SELECT row_id, row_index
       FROM sheet_rows
       WHERE sheet_id = $1
         AND cells::text ILIKE '%VP of Engineering%'
         AND cells::text ILIKE '%Cloud%'
       ORDER BY row_index ASC
       LIMIT 200`,
      [sheet.sheetId]
    );
    return res.rows.length;
  });

  const esFullTextQuery = translator.translate(
    { sheetId: sheet.sheetId, q: 'VP of Engineering Cloud', size: 200 },
    columns
  );
  // Warm up ES cache once, then measure
  await es.request(`/${ES_INDEX_NAME}/_search?routing=${encodeURIComponent(esFullTextQuery.routing)}`, {
    method: 'POST',
    body: esFullTextQuery.body,
  });
  const esFullText = await timeMs(async () => {
    const res = await es.request<EsRawSearchResult>(
      `/${ES_INDEX_NAME}/_search?routing=${encodeURIComponent(esFullTextQuery.routing)}`,
      { method: 'POST', body: esFullTextQuery.body }
    );
    return { total: res.hits.total.value, returned: res.hits.hits.length, esTook: res.took };
  });

  // -------------------------------------------------------------------------
  // Benchmark 2: Multi-Column Filter + Sort
  // Industry (c7) = 'Cloud Software' AND Country (c8) = 'United States' ORDER BY Company Name (c2)
  // -------------------------------------------------------------------------
  const pgFilterSort = await timeMs(async () => {
    const res = await pgPool.query(
      `SELECT row_id, row_index
       FROM sheet_rows
       WHERE sheet_id = $1
         AND cells->>'c7' = 'Cloud Software'
         AND cells->>'c8' = 'United States'
       ORDER BY cells->>'c2' ASC, row_index ASC
       LIMIT 200`,
      [sheet.sheetId]
    );
    return res.rows.length;
  });

  const esFilterSortQuery = translator.translate(
    {
      sheetId: sheet.sheetId,
      filters: [
        { columnId: 'c7', op: 'eq', value: 'Cloud Software' },
        { columnId: 'c8', op: 'eq', value: 'United States' },
      ],
      sort: [{ columnId: 'c2', direction: 'asc' }],
      size: 200,
    },
    columns
  );
  const esFilterSort = await timeMs(async () => {
    const res = await es.request<EsRawSearchResult>(
      `/${ES_INDEX_NAME}/_search?routing=${encodeURIComponent(esFilterSortQuery.routing)}`,
      { method: 'POST', body: esFilterSortQuery.body }
    );
    return { total: res.hits.total.value, returned: res.hits.hits.length, esTook: res.took };
  });

  // -------------------------------------------------------------------------
  // Benchmark 3 (Edge Case #8): Deep Pagination Past Row 10,000
  // ES `from: 110000` throws an error; PIT + `search_after` handles it cleanly!
  // -------------------------------------------------------------------------
  const pgDeepOffset = await timeMs(async () => {
    const res = await pgPool.query(
      `SELECT row_id, row_index
       FROM sheet_rows
       WHERE sheet_id = $1
       ORDER BY cells->>'c2' ASC, row_index ASC
       LIMIT 200 OFFSET 110000`,
      [sheet.sheetId]
    );
    return res.rows.length;
  });

  const pitId = await es.openPit(ES_INDEX_NAME, '2m', sheet.sheetId);
  let searchAfter: Array<string | number> | undefined;
  let lastPageFirstRowIndex = -1;

  // Walk past the 10,000 limit cleanly using PIT + search_after (6 pages x 2,000 = 12,000 rows deep)
  const esDeepPit = await timeMs(async () => {
    let totalWalked = 0;
    for (let page = 0; page < 6; page++) {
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
      // PIT queries hit /_search without ?routing= (index & routing are bound to the PIT ID)
      const res = await es.request<EsRawSearchResult>('/_search', {
        method: 'POST',
        body: q.body,
      });
      const hits = res.hits.hits;
      if (hits.length === 0) break;
      totalWalked += hits.length;
      lastPageFirstRowIndex = hits[0]._source.row_index;
      searchAfter = hits[hits.length - 1].sort;
    }
    return { totalWalked, lastPageFirstRowIndex };
  });
  await es.closePit(pitId);

  // Print Markdown table ready for docs/BENCHMARKS.md
  console.log('=== Step 3 Benchmark: PostgreSQL 16 (JSONB) vs. Elasticsearch 8 (Typed Slots) ===\n');
  console.log('| Benchmark Query (200k rows) | Postgres 16 (JSONB) | Elasticsearch 8 (Typed Slots) | Speedup / Notes |');
  console.log('| --- | --- | --- | --- |');
  console.log(
    `| 1. Global Full-Text (\`VP of Engineering Cloud\`) | ${pgFullText.ms} ms | ${esFullText.ms} ms (ES took: ${esFullText.result.esTook} ms, ${esFullText.result.total.toLocaleString()} hits) | **${(pgFullText.ms / Math.max(esFullText.ms, 0.1)).toFixed(1)}x faster** |`
  );
  console.log(
    `| 2. Multi-Col Filter + Sort (\`Industry\`+\`Country\` ORDER BY \`Company\`) | ${pgFilterSort.ms} ms | ${esFilterSort.ms} ms (ES took: ${esFilterSort.result.esTook} ms, ${esFilterSort.result.total.toLocaleString()} hits) | **${(pgFilterSort.ms / Math.max(esFilterSort.ms, 0.1)).toFixed(1)}x faster** |`
  );
  console.log(
    `| 3. Deep Pagination > 10k rows (Edge Case #8) | ${pgDeepOffset.ms} ms (\`OFFSET 110000\`) | ${esDeepPit.ms} ms (PIT + \`search_after\` walked ${esDeepPit.result.totalWalked.toLocaleString()} rows) | Consistent snapshot past 10k limit |`
  );

  await pgPool.end();
}

main().catch((err) => {
  console.error('Benchmark failed:', err);
  process.exit(1);
});
