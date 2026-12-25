import type { Redis } from 'ioredis';
import type { Consumer, Kafka } from 'kafkajs';
import type { Pool } from 'pg';
import {
  KAFKA_TOPICS,
  type CdcRowEvent,
  type CellState,
  type CellValue,
  type LiveCellPatchEvent,
} from '@rsd/shared';

const ES_INDEX_NAME = 'sheet_rows_v1';
const DEFAULT_ES_URL = 'http://localhost:9200';
// Flush ES _bulk when buffer hits 5 MB OR 250 ms (whichever comes first)
const MAX_BULK_BYTES = 5 * 1024 * 1024;
const FLUSH_INTERVAL_MS = 250;

interface ColumnSlotInfo {
  esSlot: string | null;
  enricherType: string | null;
}

/**
 * CDC Consumer (`cdc.sheet_rows`):
 * 1. Micro-batches mutations into ~5 MB / 250ms Elasticsearch `_bulk` partial updates
 *    (updates ONLY the mutated typed slot e.g. `n_01` without re-fetching full rows).
 * 2. Updates Tier-1 O(1) Redis KPI counters (`kpi:sheet:${sheetId}`, no TTL -> safe under volatile-lru).
 * 3. Publishes compact cell patches to Redis Pub/Sub (`sheet:updates:${sheetId}`) for Step 7 WebSockets.
 */
export class CdcConsumer {
  private readonly consumer: Consumer;
  private readonly esUrl: string;
  private readonly slotCache = new Map<string, Map<string, ColumnSlotInfo>>();
  private ndjsonLines: string[] = [];
  private bufferBytes = 0;
  private flushTimer: NodeJS.Timeout | null = null;
  private flushing = false;

  public eventsProcessed = 0;
  public esBulkFlushes = 0;
  public esDocsUpdated = 0;

  constructor(
    kafka: Kafka,
    private readonly pool: Pool,
    private readonly redis: Redis,
    opts: { groupId?: string; esUrl?: string } = {}
  ) {
    this.consumer = kafka.consumer({
      groupId: opts.groupId ?? 'cg-cdc-es-dashboard',
      maxWaitTimeInMs: 100,
    });
    this.esUrl = (opts.esUrl ?? process.env.ELASTICSEARCH_URL ?? DEFAULT_ES_URL).replace(
      /\/$/,
      ''
    );
  }

  async start(): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topic: KAFKA_TOPICS.CDC_SHEET_ROWS,
      fromBeginning: false,
    });

    this.flushTimer = setInterval(() => {
      void this.flushEsBulk();
    }, FLUSH_INTERVAL_MS);

    await this.consumer.run({
      eachMessage: async ({ message }) => {
        if (!message.value) return;
        const ev = JSON.parse(message.value.toString()) as CdcRowEvent;
        await this.handleEvent(ev);
      },
    });
  }

  async stop(): Promise<void> {
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    await this.flushEsBulk();
    await this.consumer.disconnect();
  }

  async flushEsBulk(): Promise<void> {
    if (this.flushing || this.ndjsonLines.length === 0) return;
    this.flushing = true;

    const linesToSend = this.ndjsonLines;
    const docsCount = linesToSend.length / 2;
    this.ndjsonLines = [];
    this.bufferBytes = 0;

    try {
      const payload = `${linesToSend.join('\n')}\n`;
      const res = await fetch(`${this.esUrl}/_bulk`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-ndjson' },
        body: payload,
      });
      if (!res.ok) {
        const text = await res.text();
        throw new Error(`ES CDC _bulk failed (${res.status}): ${text}`);
      }
      this.esBulkFlushes++;
      this.esDocsUpdated += docsCount;
    } finally {
      this.flushing = false;
    }
  }

  private async handleEvent(ev: CdcRowEvent): Promise<void> {
    if (ev.eventType === 'COLUMN_ADDED') {
      // Invalidate cached column -> ES slot map for this sheet
      this.slotCache.delete(ev.sheetId);
      this.eventsProcessed++;
      return;
    }

    if (!ev.rowId) {
      this.eventsProcessed++;
      return;
    }

    const colSlots = await this.getSheetSlotMap(ev.sheetId);
    const kpiKey = `kpi:sheet:${ev.sheetId}`;
    const docPatch: Record<string, unknown> = {};
    const liveCells: Record<string, CellValue> = {};
    const liveStates: Record<string, CellState> = {};
    const version = Number(ev.payload.version ?? 0);
    if (version > 0) {
      docPatch.version = version;
    }

    const pipe = this.redis.pipeline();

    if (ev.eventType === 'CELL_ENRICHED') {
      const columnId = String(ev.payload.columnId);
      const value = (ev.payload.value ?? null) as CellValue;
      const state = String(ev.payload.state ?? 'DONE') as CellState;

      liveCells[columnId] = value;
      liveStates[columnId] = state;

      const slotInfo = colSlots.get(columnId);
      if (slotInfo?.esSlot && value !== null) {
        docPatch[slotInfo.esSlot] = value;
      }

      // Tier-1 O(1) Redis KPI Counter updates (NO TTL -> immune to volatile-lru!)
      if (state === 'DONE') {
        pipe.hincrby(kpiKey, 'enriched_cells', 1);
        if (slotInfo?.enricherType === 'annual_revenue' && typeof value === 'number') {
          pipe.hincrbyfloat(kpiKey, 'total_revenue', value);
        }
      } else if (state === 'RESTRICTED') {
        pipe.hincrby(kpiKey, 'restricted_cells', 1);
      }
      if (version > 0) {
        pipe.hset(kpiKey, 'current_version', String(version));
      }
    } else if (ev.eventType === 'ROW_UPDATED') {
      const cells = (ev.payload.cells ?? {}) as Record<string, CellValue>;
      const cellStates = (ev.payload.cellStates ?? {}) as Record<string, CellState>;
      Object.assign(liveCells, cells);
      Object.assign(liveStates, cellStates);

      for (const [colId, val] of Object.entries(cells)) {
        const slotInfo = colSlots.get(colId);
        if (slotInfo?.esSlot && val !== null) {
          docPatch[slotInfo.esSlot] = val;
        }
      }
      if (version > 0) {
        pipe.hset(kpiKey, 'current_version', String(version));
      }
    }

    // Publish compact live patch onto Redis Pub/Sub for Step 7's WebSocket Gateway
    const liveEvent: LiveCellPatchEvent = {
      sheetId: ev.sheetId,
      rowId: ev.rowId,
      cells: liveCells,
      cellStates: liveStates,
      version,
    };
    pipe.publish(`sheet:updates:${ev.sheetId}`, JSON.stringify(liveEvent));
    await pipe.exec();

    // Queue Elasticsearch partial update (`doc_as_upsert: false` updates only mutated slots!)
    if (Object.keys(docPatch).length > 0) {
      const actionLine = JSON.stringify({
        update: {
          _index: ES_INDEX_NAME,
          _id: `${ev.sheetId}:${ev.rowId}`,
          routing: ev.sheetId,
        },
      });
      const bodyLine = JSON.stringify({ doc: docPatch });
      const bytes = Buffer.byteLength(actionLine) + Buffer.byteLength(bodyLine) + 2;

      if (this.bufferBytes + bytes >= MAX_BULK_BYTES) {
        await this.flushEsBulk();
      }
      this.ndjsonLines.push(actionLine, bodyLine);
      this.bufferBytes += bytes;
    }

    this.eventsProcessed++;
  }

  private async getSheetSlotMap(
    sheetId: string
  ): Promise<Map<string, ColumnSlotInfo>> {
    const cached = this.slotCache.get(sheetId);
    if (cached) return cached;

    const { rows } = await this.pool.query(
      `SELECT column_id, es_slot, enricher_type
       FROM sheet_columns
       WHERE sheet_id = $1`,
      [sheetId]
    );

    const map = new Map<string, ColumnSlotInfo>();
    for (const r of rows) {
      map.set(String(r.column_id), {
        esSlot: r.es_slot ? String(r.es_slot) : null,
        enricherType: r.enricher_type ? String(r.enricher_type) : null,
      });
    }
    this.slotCache.set(sheetId, map);
    return map;
  }
}
