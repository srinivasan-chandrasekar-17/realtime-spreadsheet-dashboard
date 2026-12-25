import 'dotenv/config';
import { Pool } from 'pg';
import type { CellState, CellValue, SheetRow } from '@rsd/shared';

const DEFAULT_DATABASE_URL =
  'postgres://sheetadmin:sheetpass@localhost:5433/spreadsheet_db';

export function createWorkerPgPool(): Pool {
  return new Pool({
    connectionString: process.env.DATABASE_URL ?? DEFAULT_DATABASE_URL,
    max: 15,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
  });
}

export interface UpsertEnrichedParams {
  jobId: string;
  tenantId: string;
  sheetId: string;
  rowId: string;
  columnId: string;
  value: CellValue;
  state: Extract<CellState, 'DONE' | 'RESTRICTED' | 'FAILED'>;
  creditsToCharge: number;
  forceOverwriteStale?: boolean;
}

/**
 * Worker-side row store for reading viewport/bucket slices and performing
 * idempotent enrichment writes + credit_ledger + Transactional Outbox in 1 ACID transaction.
 */
export class WorkerRowStore {
  constructor(private readonly pool: Pool) {}

  async getViewportRows(
    sheetId: string,
    startIndex: number,
    endIndex: number
  ): Promise<SheetRow[]> {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, row_id, row_index, bucket_id, cells, cell_states, dnc_flag, version, updated_at
       FROM sheet_rows
       WHERE sheet_id = $1 AND row_index BETWEEN $2 AND $3
       ORDER BY row_index ASC`,
      [sheetId, startIndex, endIndex]
    );
    return rows.map(mapRow);
  }

  async getRowsByIds(sheetId: string, rowIds: string[]): Promise<SheetRow[]> {
    if (rowIds.length === 0) return [];
    const { rows } = await this.pool.query(
      `SELECT sheet_id, row_id, row_index, bucket_id, cells, cell_states, dnc_flag, version, updated_at
       FROM sheet_rows
       WHERE sheet_id = $1 AND row_id = ANY($2::uuid[])
       ORDER BY row_index ASC`,
      [sheetId, rowIds]
    );
    return rows.map(mapRow);
  }

  async getBucketRows(sheetId: string, bucketId: number): Promise<SheetRow[]> {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, row_id, row_index, bucket_id, cells, cell_states, dnc_flag, version, updated_at
       FROM sheet_rows
       WHERE sheet_id = $1 AND bucket_id = $2
       ORDER BY row_index ASC`,
      [sheetId, bucketId]
    );
    return rows.map(mapRow);
  }

  /**
   * Idempotent enrichment commit (Edge Cases #1, #3, #9):
   * - If cell_states[columnId] is already DONE or RESTRICTED (e.g. P0 beat P2, or P2 crashed & replayed),
   *   skips cleanly without charging credits or emitting duplicate outbox events.
   * - `credit_ledger` uses `ON CONFLICT (idempotency_key) DO NOTHING` as a second safety net!
   */
  async upsertEnrichedCell(
    params: UpsertEnrichedParams
  ): Promise<{ applied: boolean; version: number | null }> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');

      const rowRes = await client.query(
        `SELECT cell_states, dnc_flag FROM sheet_rows
         WHERE sheet_id = $1 AND row_id = $2
         FOR UPDATE`,
        [params.sheetId, params.rowId]
      );
      if (rowRes.rows.length === 0) {
        await client.query('ROLLBACK');
        return { applied: false, version: null };
      }

      const currentState = rowRes.rows[0].cell_states?.[params.columnId];
      const alreadyFinal =
        currentState === 'DONE' || currentState === 'RESTRICTED';
      if (alreadyFinal && !(params.forceOverwriteStale && currentState === 'STALE')) {
        await client.query('ROLLBACK');
        return { applied: false, version: null };
      }

      const effectiveState: CellState = rowRes.rows[0].dnc_flag
        ? 'RESTRICTED'
        : params.state;
      const effectiveCredits =
        effectiveState === 'RESTRICTED' ? 0 : params.creditsToCharge;
      const effectiveValue = effectiveState === 'RESTRICTED' ? null : params.value;

      if (effectiveCredits > 0) {
        // Idempotency key guarantees 0 double-charges even if P0 and P2 race or a worker crashes mid-bucket
        const idempotencyKey = `${params.jobId}:${params.sheetId}:${params.rowId}:${params.columnId}`;
        await client.query(
          `INSERT INTO credit_ledger
             (idempotency_key, tenant_id, sheet_id, row_id, column_id, credits_charged)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (idempotency_key) DO NOTHING`,
          [
            idempotencyKey,
            params.tenantId,
            params.sheetId,
            params.rowId,
            params.columnId,
            effectiveCredits,
          ]
        );
      }

      const verRes = await client.query(
        `UPDATE sheets
         SET version = version + 1, updated_at = NOW()
         WHERE sheet_id = $1
         RETURNING version`,
        [params.sheetId]
      );
      const newVersion = Number(verRes.rows[0].version);

      await client.query(
        `UPDATE sheet_rows
         SET cells = cells || $3::jsonb,
             cell_states = cell_states || $4::jsonb,
             version = $5,
             updated_at = NOW()
         WHERE sheet_id = $1 AND row_id = $2`,
        [
          params.sheetId,
          params.rowId,
          JSON.stringify({ [params.columnId]: effectiveValue }),
          JSON.stringify({ [params.columnId]: effectiveState }),
          newVersion,
        ]
      );

      await client.query(
        `INSERT INTO outbox_events (sheet_id, row_id, event_type, payload)
         VALUES ($1, $2, 'CELL_ENRICHED', $3::jsonb)`,
        [
          params.sheetId,
          params.rowId,
          JSON.stringify({
            sheetId: params.sheetId,
            rowId: params.rowId,
            columnId: params.columnId,
            value: effectiveValue,
            state: effectiveState,
            version: newVersion,
          }),
        ]
      );

      await client.query('COMMIT');
      return { applied: true, version: newVersion };
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
}

function mapRow(r: Record<string, unknown>): SheetRow {
  return {
    sheetId: String(r.sheet_id),
    rowId: String(r.row_id),
    rowIndex: Number(r.row_index),
    bucketId: Number(r.bucket_id),
    cells: (r.cells ?? {}) as Record<string, CellValue>,
    cellStates: (r.cell_states ?? {}) as Record<string, CellState>,
    dncFlag: Boolean(r.dnc_flag),
    version: Number(r.version),
    updatedAt: (r.updated_at as Date).toISOString(),
  };
}
