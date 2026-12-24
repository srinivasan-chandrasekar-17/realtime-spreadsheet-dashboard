import 'dotenv/config';
import type { ColumnDataType, SheetColumn, SheetRow } from '@rsd/shared';

export const ES_INDEX_NAME = 'sheet_rows_v1';
const DEFAULT_ES_URL = 'http://localhost:9200';

const SLOT_LIMITS: Record<ColumnDataType, { prefix: string; count: number }> = {
  string: { prefix: 's', count: 20 },
  number: { prefix: 'n', count: 10 },
  date: { prefix: 'd', count: 5 },
  boolean: { prefix: 'b', count: 5 },
};

/**
 * Allocates the next free typed ES slot (e.g. s_09, n_01) for a newly added column.
 * Returns null if the sheet exhausted its typed pool -> falls back to `overflow` (flattened).
 */
export function allocateNextEsSlot(
  dataType: ColumnDataType,
  usedSlots: Set<string>
): string | null {
  const { prefix, count } = SLOT_LIMITS[dataType];
  for (let i = 1; i <= count; i++) {
    const candidate = `${prefix}_${String(i).padStart(2, '0')}`;
    if (!usedSlots.has(candidate)) {
      return candidate;
    }
  }
  return null;
}

/**
 * Converts a Postgres sheet_row into an Elasticsearch Typed Slot document.
 * - Mapped columns go into s_XX / n_XX / d_XX / b_XX
 * - Unmapped columns go into `overflow` (flattened)
 * - All string values are concatenated into `_all_text` for sub-100ms global full-text search
 */
export function rowToEsDocument(
  row: Pick<SheetRow, 'sheetId' | 'rowId' | 'rowIndex' | 'bucketId' | 'cells' | 'dncFlag' | 'version'>,
  columns: SheetColumn[]
): Record<string, unknown> {
  const doc: Record<string, unknown> = {
    sheet_id: row.sheetId,
    row_id: row.rowId,
    row_index: row.rowIndex,
    bucket_id: row.bucketId,
    dnc_flag: row.dncFlag,
    version: row.version,
  };

  const allTextParts: string[] = [];
  const overflow: Record<string, string> = {};

  for (const col of columns) {
    const val = row.cells[col.columnId];
    if (val === undefined || val === null) continue;

    if (col.esSlot) {
      doc[col.esSlot] = val;
    } else {
      overflow[col.columnId] = String(val);
    }

    if (typeof val === 'string' && val.length > 0) {
      allTextParts.push(val);
    }
  }

  doc._all_text = allTextParts.join(' ');
  if (Object.keys(overflow).length > 0) {
    doc.overflow = overflow;
  }

  return doc;
}

/**
 * Lightweight, zero-dependency Elasticsearch 8 HTTP client using Node 21 native fetch.
 * Supports _bulk NDJSON ingestion, _routing=sheet_id, and Point-in-Time (PIT) cursors.
 */
export class EsHttpClient {
  private readonly baseUrl: string;

  constructor(baseUrl = process.env.ELASTICSEARCH_URL ?? DEFAULT_ES_URL) {
    this.baseUrl = baseUrl.replace(/\/$/, '');
  }

  async request<T = unknown>(
    path: string,
    options: { method?: string; body?: unknown; contentType?: string } = {}
  ): Promise<T> {
    const headers: Record<string, string> = {};
    let bodyStr: string | undefined;

    if (options.body !== undefined) {
      headers['Content-Type'] = options.contentType ?? 'application/json';
      bodyStr =
        typeof options.body === 'string'
          ? options.body
          : JSON.stringify(options.body);
    }

    const res = await fetch(`${this.baseUrl}${path}`, {
      method: options.method ?? 'GET',
      headers,
      body: bodyStr,
    });

    const text = await res.text();
    if (!res.ok) {
      throw new Error(`ES ${options.method ?? 'GET'} ${path} failed (${res.status}): ${text}`);
    }
    return (text ? JSON.parse(text) : {}) as T;
  }

  async indexExists(index = ES_INDEX_NAME): Promise<boolean> {
    const res = await fetch(`${this.baseUrl}/${index}`, { method: 'HEAD' });
    return res.status === 200;
  }

  /** Sends an NDJSON _bulk payload (tuned for ~5 MB batches). */
  async bulk(ndjsonPayload: string): Promise<{ errors: boolean; took: number; itemsCount: number }> {
    const res = await this.request<{ errors: boolean; took: number; items: unknown[] }>(
      '/_bulk',
      {
        method: 'POST',
        body: ndjsonPayload,
        contentType: 'application/x-ndjson',
      }
    );
    return {
      errors: res.errors,
      took: res.took,
      itemsCount: res.items.length,
    };
  }

  async refresh(index = ES_INDEX_NAME): Promise<void> {
    await this.request(`/${index}/_refresh`, { method: 'POST' });
  }

  /**
   * Opens a Point in Time (PIT) snapshot for Edge Case #8 (deep pagination past 10k rows).
   * WHY PIT? Without PIT, live enrichment updates during pagination can shift sort order
   * and cause skipped or duplicate rows across pages.
   * NOTE: In ES 8, `_routing` must be specified when opening the PIT (not on `/_search`).
   */
  async openPit(
    index = ES_INDEX_NAME,
    keepAlive = '2m',
    routing?: string
  ): Promise<string> {
    const routingParam = routing ? `&routing=${encodeURIComponent(routing)}` : '';
    const res = await this.request<{ id: string }>(
      `/${index}/_pit?keep_alive=${encodeURIComponent(keepAlive)}${routingParam}`,
      { method: 'POST' }
    );
    return res.id;
  }

  async closePit(pitId: string): Promise<void> {
    await this.request('/_pit', {
      method: 'DELETE',
      body: { id: pitId },
    });
  }
}
