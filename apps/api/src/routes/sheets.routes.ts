import { randomUUID } from 'node:crypto';
import type { FastifyInstance } from 'fastify';
import type { Redis } from 'ioredis';
import type {
  CellValue,
  ColumnDataType,
  EnricherType,
  JobControlState,
  SheetSearchRequest,
} from '@rsd/shared';
import type { DashboardService } from '../analytics/dashboard.service.js';
import type { ApiEnrichProducer } from '../kafka/api-enrich-producer.js';
import type { SheetReadRepo } from '../repositories/sheet-read.repo.js';
import type { SheetWriteRepo } from '../repositories/sheet-write.repo.js';
import {
  allocateNextEsSlot,
  ES_INDEX_NAME,
  type EsHttpClient,
} from '../search/es-client.js';
import { EsSlotQueryTranslator } from '../search/es-slot-query-translator.js';
import type { WsGateway } from '../ws/ws-gateway.js';

export interface RouteDeps {
  readRepo: SheetReadRepo;
  writeRepo: SheetWriteRepo;
  es: EsHttpClient;
  redis: Redis;
  dashboard: DashboardService;
  enrichProducer: ApiEnrichProducer;
  wsGateway: WsGateway;
}

const translator = new EsSlotQueryTranslator();

export async function registerRoutes(
  app: FastifyInstance,
  deps: RouteDeps
): Promise<void> {
  app.get('/health', async () => ({ status: 'ok', ts: Date.now() }));

  // WebSocket endpoint for live 150ms ENRICH_PATCH stream + VIEWPORT_JUMP P0 triggers
  app.get('/ws', { websocket: true }, (socket) => {
    deps.wsGateway.handleConnection(socket);
  });

  // List all sheets
  app.get('/api/sheets', async () => {
    const sheets = await deps.readRepo.listSheets();
    return { sheets };
  });

  // Get sheet metadata + ordered columns (LexoRank order)
  app.get<{ Params: { sheetId: string } }>(
    '/api/sheets/:sheetId',
    async (req, reply) => {
      const sheet = await deps.readRepo.getSheet(req.params.sheetId);
      if (!sheet) return reply.code(404).send({ error: 'Sheet not found' });
      const columns = await deps.readRepo.getColumns(req.params.sheetId);
      return { sheet, columns };
    }
  );

  // O(log N) viewport slice (200-row LRU block fetch)
  app.get<{
    Params: { sheetId: string };
    Querystring: { start?: string; limit?: string };
  }>('/api/sheets/:sheetId/rows', async (req) => {
    const start = Math.max(0, Number(req.query.start ?? 0));
    const limit = Math.min(1000, Math.max(1, Number(req.query.limit ?? 200)));
    const rows = await deps.readRepo.getViewportRows(
      req.params.sheetId,
      start,
      limit
    );
    return { start, limit, count: rows.length, rows };
  });

  // Edge Case #10: WebSocket disconnect & reconnect catch-up
  app.get<{
    Params: { sheetId: string };
    Querystring: { since_version?: string; limit?: string };
  }>('/api/sheets/:sheetId/deltas', async (req) => {
    const sinceVersion = Number(req.query.since_version ?? 0);
    const limit = Math.min(5000, Math.max(1, Number(req.query.limit ?? 2000)));
    const [sheet, deltas] = await Promise.all([
      deps.readRepo.getSheet(req.params.sheetId),
      deps.readRepo.getDeltasSinceVersion(
        req.params.sheetId,
        sinceVersion,
        limit
      ),
    ]);
    return {
      sheetId: req.params.sheetId,
      sinceVersion,
      currentVersion: sheet?.version ?? sinceVersion,
      count: deltas.length,
      deltas,
    };
  });

  // Elasticsearch Typed Slot Pooling Search / Multi-Col Filter / Sort + PIT Deep Pagination
  app.post<{
    Params: { sheetId: string };
    Body: Omit<SheetSearchRequest, 'sheetId'> & { openPit?: boolean };
  }>('/api/sheets/:sheetId/search', async (req) => {
    const sheetId = req.params.sheetId;
    const columns = await deps.readRepo.getColumns(sheetId);

    let pitId = req.body.pitId;
    if (req.body.openPit && !pitId) {
      pitId = await deps.es.openPit(ES_INDEX_NAME, '2m', sheetId);
    }

    const translated = translator.translate(
      { ...req.body, sheetId, pitId },
      columns
    );

    const path = pitId
      ? '/_search'
      : `/${ES_INDEX_NAME}/_search?routing=${encodeURIComponent(translated.routing)}`;

    const raw = await deps.es.request<{
      took: number;
      hits: {
        total: { value: number };
        hits: Array<{
          _source: { row_id: string; row_index: number; bucket_id: number };
          sort: Array<string | number>;
        }>;
      };
    }>(path, { method: 'POST', body: translated.body });

    const hits = raw.hits.hits.map((h) => ({
      rowId: h._source.row_id,
      rowIndex: h._source.row_index,
      bucketId: h._source.bucket_id,
      sortValues: h.sort,
    }));

    return {
      total: raw.hits.total.value,
      tookMs: raw.took,
      pitId,
      nextSearchAfter:
        hits.length > 0 ? hits[hits.length - 1].sortValues : undefined,
      hits,
    };
  });

  // Dynamic Column Add (Zero ALTER TABLE + auto Typed ES Slot allocation)
  app.post<{
    Params: { sheetId: string };
    Body: {
      displayName: string;
      dataType: ColumnDataType;
      enricherType?: EnricherType | null;
      dependsOn?: string[];
    };
  }>('/api/sheets/:sheetId/columns', async (req) => {
    const existingCols = await deps.readRepo.getColumns(req.params.sheetId);
    const usedSlots = new Set(
      existingCols.map((c) => c.esSlot).filter((s): s is string => Boolean(s))
    );
    const esSlot = allocateNextEsSlot(req.body.dataType, usedSlots);

    const column = await deps.writeRepo.addColumn({
      sheetId: req.params.sheetId,
      displayName: req.body.displayName,
      dataType: req.body.dataType,
      esSlot,
      enricherType: req.body.enricherType ?? null,
      dependsOn: req.body.dependsOn ?? [],
    });
    return { column };
  });

  // Rename or LexoRank Reorder column (O(1) single-row update)
  app.patch<{
    Params: { sheetId: string; columnId: string };
    Body: {
      displayName?: string;
      prevPosition?: string | null;
      nextPosition?: string | null;
    };
  }>('/api/sheets/:sheetId/columns/:columnId', async (req) => {
    const { sheetId, columnId } = req.params;
    if (req.body.displayName) {
      await deps.writeRepo.renameColumn(sheetId, columnId, req.body.displayName);
    }
    let position: string | undefined;
    if (
      req.body.prevPosition !== undefined ||
      req.body.nextPosition !== undefined
    ) {
      position = await deps.writeRepo.reorderColumn(
        sheetId,
        columnId,
        req.body.prevPosition ?? null,
        req.body.nextPosition ?? null
      );
    }
    return { ok: true, columnId, position };
  });

  // Edge Cases #6 & #7: Concurrent-safe JSONB || cell patch + depends_on STALE -> P1 re-enrich
  app.patch<{
    Params: { sheetId: string; rowId: string };
    Body: { cells: Record<string, CellValue>; autoReEnrich?: boolean };
  }>('/api/sheets/:sheetId/rows/:rowId', async (req) => {
    const { sheetId, rowId } = req.params;
    const { version, staleColumnIds } = await deps.writeRepo.patchRowCells(
      sheetId,
      rowId,
      req.body.cells
    );

    // If an input column changed, auto-enqueue P1 interactive re-enrich for dependent STALE columns
    if (req.body.autoReEnrich !== false && staleColumnIds.length > 0) {
      const cols = await deps.readRepo.getColumns(sheetId);
      const sheet = await deps.readRepo.getSheet(sheetId);
      for (const colId of staleColumnIds) {
        const col = cols.find((c) => c.columnId === colId);
        if (col?.enricherType) {
          await deps.enrichProducer.enqueueInteractiveP1({
            jobId: `re-enrich-${randomUUID().slice(0, 8)}`,
            tenantId: sheet?.tenantId ?? 'tenant-acme',
            sheetId,
            rowIds: [rowId],
            columnId: col.columnId,
            enricherType: col.enricherType,
          });
        }
      }
    }

    return { ok: true, version, staleColumnIds };
  });

  // Start a full 200k-row enrichment job (P0 visible rows + P2 200 buckets)
  app.post<{
    Params: { sheetId: string };
    Body: {
      columnId: string;
      enricherType: EnricherType;
      viewportStart?: number;
      viewportEnd?: number;
      maxBuckets?: number;
    };
  }>('/api/sheets/:sheetId/enrich', async (req, reply) => {
    const sheet = await deps.readRepo.getSheet(req.params.sheetId);
    if (!sheet) return reply.code(404).send({ error: 'Sheet not found' });

    const jobId = `job-${randomUUID().slice(0, 8)}`;
    await deps.redis.set(`job:state:${jobId}`, 'RUNNING');

    const viewportStart = req.body.viewportStart ?? 0;
    const viewportEnd = req.body.viewportEnd ?? 199;

    // 1. Immediately enqueue visible viewport to P0 Fast Lane (<1s SLA)
    await deps.enrichProducer.enqueueViewportP0({
      jobId,
      tenantId: sheet.tenantId,
      sheetId: sheet.sheetId,
      columnId: req.body.columnId,
      enricherType: req.body.enricherType,
      startIndex: viewportStart,
      endIndex: viewportEnd,
      expiresAt: Date.now() + 10_000,
    });

    // 2. Fan out all buckets (0..199) to P2 Bulk Lane keyed by sheetId:bucketId
    const totalBuckets = Math.min(
      req.body.maxBuckets ?? 200,
      Math.ceil(sheet.rowCount / 1_000)
    );
    const bucketMsgs = [];
    for (let b = 0; b < totalBuckets; b++) {
      bucketMsgs.push({
        jobId,
        tenantId: sheet.tenantId,
        sheetId: sheet.sheetId,
        bucketId: b,
        columnId: req.body.columnId,
        enricherType: req.body.enricherType,
        attempt: 0,
      });
    }
    await deps.enrichProducer.enqueueBulkBucketsP2(bucketMsgs);

    return {
      jobId,
      sheetId: sheet.sheetId,
      columnId: req.body.columnId,
      enqueuedBuckets: totalBuckets,
    };
  });

  // HTTP endpoint to trigger a P0 scroll jump (e.g. row 110,000 mid-backfill)
  app.post<{
    Params: { sheetId: string };
    Body: {
      jobId: string;
      columnId: string;
      enricherType: EnricherType;
      startIndex: number;
      endIndex: number;
    };
  }>('/api/sheets/:sheetId/enrich/viewport', async (req) => {
    await deps.enrichProducer.enqueueViewportP0({
      jobId: req.body.jobId,
      tenantId: 'tenant-acme',
      sheetId: req.params.sheetId,
      columnId: req.body.columnId,
      enricherType: req.body.enricherType,
      startIndex: req.body.startIndex,
      endIndex: req.body.endIndex,
      expiresAt: Date.now() + 5_000,
    });
    return { ok: true };
  });

  // Edge Case #5: Pause / Resume / Cancel mid-200k enrichment job via Redis
  app.post<{
    Params: { jobId: string };
    Body: { state: JobControlState };
  }>('/api/jobs/:jobId/control', async (req) => {
    await deps.redis.set(`job:state:${req.params.jobId}`, req.body.state);
    return { jobId: req.params.jobId, state: req.body.state };
  });

  // Tier-1 Live KPI Cards (O(1) <2ms from Redis)
  app.get<{ Params: { sheetId: string } }>(
    '/api/sheets/:sheetId/dashboard/kpis',
    async (req) => deps.dashboard.getTier1Kpis(req.params.sheetId)
  );

  // Tier-2 Grouped Charts (ES doc_values aggregations)
  app.get<{ Params: { sheetId: string } }>(
    '/api/sheets/:sheetId/dashboard/charts',
    async (req) => deps.dashboard.getTier2Charts(req.params.sheetId)
  );
}
