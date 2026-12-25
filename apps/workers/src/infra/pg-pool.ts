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

  /**
   * Batch-commits a slice of enriched cells (e.g. 25 rows) in ONE Postgres transaction.
   * WHY? Avoids 25 concurrent transactions contending on the single `sheets(sheet_id)` version
   * row lock and keeps P0 viewport enrichment well under the <1s SLA!
   */
  async upsertEnrichedBatch(
    items: UpsertEnrichedParams[]
  ): Promise<{ appliedCount: number; skippedCount: number }> {
    if (items.length === 0) return { appliedCount: 0, skippedCount: 0 };

    const sheetId = items[0].sheetId;
    const client = await this.pool.connect();
    let appliedCount = 0;
    let skippedCount = 0;

    try {
      await client.query('BEGIN');

      // Consistent lock ordering (sheet_rows ORDER BY row_id ASC -> sheets) prevents AB-BA deadlocks
      const rowIds = items.map((i) => i.rowId);
      const existingRes = await client.query(
        `SELECT row_id, cell_states, dnc_flag
         FROM sheet_rows
         WHERE sheet_id = $1 AND row_id = ANY($2::uuid[])
         ORDER BY row_id ASC
         FOR UPDATE`,
        [sheetId, rowIds]
      );

      // Single version bump for the whole batch (eliminates hot-row lock contention on `sheets`)
      const verRes = await client.query(
        `UPDATE sheets
         SET version = version + 1, updated_at = NOW()
         WHERE sheet_id = $1
         RETURNING version`,
        [sheetId]
      );
      const newVersion = Number(verRes.rows[0].version);
      const existingMap = new Map<
        string,
        { cellStates: Record<string, string>; dncFlag: boolean }
      >(
        existingRes.rows.map((r) => [
          String(r.row_id),
          { cellStates: r.cell_states ?? {}, dncFlag: Boolean(r.dnc_flag) },
        ])
      );

      for (const params of items) {
        const existing = existingMap.get(params.rowId);
        if (!existing) {
          skippedCount++;
          continue;
        }
        const currentState = existing.cellStates[params.columnId];
        if (currentState === 'DONE' || currentState === 'RESTRICTED') {
          skippedCount++;
          continue;
        }

        const effectiveState: CellState = existing.dncFlag
          ? 'RESTRICTED'
          : params.state;
        const effectiveCredits =
          effectiveState === 'RESTRICTED' ? 0 : params.creditsToCharge;
        const effectiveValue =
          effectiveState === 'RESTRICTED' ? null : params.value;

        if (effectiveCredits > 0) {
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

        appliedCount++;
      }

      await client.query('COMMIT');
      return { appliedCount, skippedCount };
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
