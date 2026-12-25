import 'dotenv/config';
import { Redis } from 'ioredis';
import WebSocket from 'ws';
import type { LiveCellPatchEvent, WsServerMessage } from '@rsd/shared';
import { buildApiServer } from '../apps/api/src/index.js';
import { pgPool } from '../apps/api/src/db/pool.js';
import { SheetReadRepo } from '../apps/api/src/repositories/sheet-read.repo.js';

async function main() {
  const { app, wsGateway, cleanup } = await buildApiServer();
  const port = 3099; // Ephemeral test port so it won't clash with a running dev server
  await app.listen({ port, host: '127.0.0.1' });

  const readRepo = new SheetReadRepo(pgPool);
  const redisPub = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6379');

  const sheets = await readRepo.listSheets();
  if (sheets.length === 0) {
    throw new Error('No seeded sheet found. Run `npm run db:seed` first.');
  }
  const sheet = sheets[0];
  const sampleRows = await readRepo.getViewportRows(sheet.sheetId, 0, 1);
  const targetRow = sampleRows[0];

  console.log('=== Step 7 WebSocket 150ms Batcher & Delta Catch-Up Verification ===\n');

  // 1. Connect WebSocket client & SUBSCRIBE to sheet
  const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
  const receivedFrames: WsServerMessage[] = [];

  await new Promise<void>((resolve, reject) => {
    ws.on('open', () => {
      ws.send(JSON.stringify({ type: 'SUBSCRIBE', sheetId: sheet.sheetId }));
    });
    ws.on('message', (data) => {
      const msg = JSON.parse(data.toString()) as WsServerMessage;
      receivedFrames.push(msg);
      if (msg.type === 'SUBSCRIBED') resolve();
    });
    ws.on('error', reject);
  });

  // 2. Blast 100 rapid updates onto Redis Pub/Sub within ~10ms -> prove 150ms coalescing!
  const pipe = redisPub.pipeline();
  for (let i = 0; i < 100; i++) {
    const ev: LiveCellPatchEvent = {
      sheetId: sheet.sheetId,
      rowId: `synthetic-row-${i % 40}`, // 40 unique rows across 100 events -> merges same-row updates!
      cells: { c10: 10_000_000 + i * 100_000 },
      cellStates: { c10: 'DONE' },
      version: sheet.version + i + 1,
    };
    pipe.publish(`sheet:updates:${sheet.sheetId}`, JSON.stringify(ev));
  }
  await pipe.exec();

  // Wait one 150ms flush window + small buffer
  await new Promise((r) => setTimeout(r, 320));

  const enrichFrames = receivedFrames.filter((f) => f.type === 'ENRICH_PATCH');
  const totalPatchesInFrames = enrichFrames.reduce(
    (sum, f) => sum + (f.type === 'ENRICH_PATCH' ? f.patches.length : 0),
    0
  );
  console.log(
    `1. 150ms ENRICH_PATCH Batcher: 100 rapid Redis Pub/Sub events -> coalesced into ${enrichFrames.length} WebSocket frame(s) carrying ${totalPatchesInFrames} merged row patches (gateway framesSent=${wsGateway.framesSent})`
  );

  // 3. Edge Case #10: Simulate WebSocket disconnect -> row mutates while offline -> reconnect /deltas catch-up!
  const versionBeforeDisconnect = (await readRepo.getSheet(sheet.sheetId))!.version;
  ws.close();
  await new Promise((r) => setTimeout(r, 50));

  // Mutate a row via REST PATCH while the client is offline
  const patchRes = await fetch(
    `http://127.0.0.1:${port}/api/sheets/${sheet.sheetId}/rows/${targetRow.rowId}`,
    {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        cells: { c5: `VP of Platform (offline-edit-${Date.now() % 1000})` },
        autoReEnrich: false,
      }),
    }
  );
  const patchJson = (await patchRes.json()) as { version: number };

  // Client reconnects and calls /deltas?since_version=X
  const deltaRes = await fetch(
    `http://127.0.0.1:${port}/api/sheets/${sheet.sheetId}/deltas?since_version=${versionBeforeDisconnect}`
  );
  const deltaJson = (await deltaRes.json()) as {
    count: number;
    currentVersion: number;
    deltas: Array<{ rowId: string; version: number }>;
  };

  console.log(
    `2. Edge Case #10 (Reconnect Delta Catch-Up): offline edit bumped version ${versionBeforeDisconnect} -> ${patchJson.version}; /deltas?since_version=${versionBeforeDisconnect} returned ${deltaJson.count} missed row(s) (currentVersion=${deltaJson.currentVersion})`
  );

  // 4. Verify Tier-1 KPI endpoint over HTTP
  const kpiRes = await fetch(
    `http://127.0.0.1:${port}/api/sheets/${sheet.sheetId}/dashboard/kpis`
  );
  const kpis = await kpiRes.json();
  console.log('3. HTTP GET /dashboard/kpis:', kpis);

  await redisPub.quit();
  await app.close();
  await cleanup();
  await pgPool.end();
}

main().catch((err) => {
  console.error('Step 7 verification failed:', err);
  process.exit(1);
});
