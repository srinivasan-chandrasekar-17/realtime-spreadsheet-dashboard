import type { Pool, PoolClient } from 'pg';
import {
  initialRank,
  midpointRank,
  type CellState,
  type CellValue,
  type ColumnDataType,
  type EnricherType,
  type Sheet,
  type SheetColumn,
} from '@rsd/shared';

export interface AddColumnInput {
  sheetId: string;
  displayName: string;
  dataType: ColumnDataType;
  esSlot?: string | null;
  enricherType?: EnricherType | null;
  dependsOn?: string[];
}

export interface EnrichCellInput {
  jobId: string;
  tenantId: string;
  sheetId: string;
  rowId: string;
  columnId: string;
  value: CellValue;
  state: Extract<CellState, 'DONE' | 'RESTRICTED' | 'FAILED'>;
  creditsToCharge: number;
}

/**
 * CQRS Write Repository:
 * - Zero ALTER TABLE dynamic column operations (immutable c1..cN keys + LexoRank)
 * - Atomic JSONB `||` merges for concurrent edits on different columns of the same row
 * - Transactional Outbox writes in the SAME ACID transaction as row mutations
 * - Idempotent credit_ledger charging (ON CONFLICT DO NOTHING)
 */
export class SheetWriteRepo {
  constructor(private readonly pool: Pool) {}

  async createSheet(tenantId: string, name: string): Promise<Sheet> {
    const { rows } = await this.pool.query(
      `INSERT INTO sheets (tenant_id, name)
       VALUES ($1, $2)
       RETURNING sheet_id, tenant_id, name, row_count, next_col_seq, version, created_at, updated_at`,
      [tenantId, name]
    );
    const r = rows[0];
    return {
      sheetId: r.sheet_id,
      tenantId: r.tenant_id,
      name: r.name,
      rowCount: Number(r.row_count),
      nextColSeq: Number(r.next_col_seq),
      version: Number(r.version),
      createdAt: r.created_at.toISOString(),
      updatedAt: r.updated_at.toISOString(),
    };
  }

  /**
   * Dynamically adds a new column at runtime with ZERO ALTER TABLE migrations.
   * Atomically increments sheets.next_col_seq to mint an immutable key ('c10', 'c11', ...).
   */
  async addColumn(input: AddColumnInput): Promise<SheetColumn> {
    return this.withTransaction(async (client) => {
      const seqRes = await client.query(
        `UPDATE sheets
         SET next_col_seq = next_col_seq + 1, updated_at = NOW()
         WHERE sheet_id = $1
         RETURNING next_col_seq - 1 AS assigned_seq`,
        [input.sheetId]
      );
      if (seqRes.rows.length === 0) {
        throw new Error(`Sheet not found: ${input.sheetId}`);
      }

      const assignedSeq = Number(seqRes.rows[0].assigned_seq);
      const columnId = `c${assignedSeq}`;

      // Place after the current rightmost column using LexoRank
      const lastPosRes = await client.query(
        `SELECT position FROM sheet_columns
         WHERE sheet_id = $1
         ORDER BY position DESC
         LIMIT 1`,
        [input.sheetId]
      );
      const position =
        lastPosRes.rows.length === 0
          ? initialRank(0)
          : midpointRank(lastPosRes.rows[0].position, null);

      const { rows } = await client.query(
        `INSERT INTO sheet_columns
           (sheet_id, column_id, display_name, data_type, position, es_slot, enricher_type, depends_on)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         RETURNING sheet_id, column_id, display_name, data_type, position, es_slot, enricher_type, depends_on, created_at`,
        [
          input.sheetId,
          columnId,
          input.displayName,
          input.dataType,
          position,
          input.esSlot ?? null,
          input.enricherType ?? null,
          input.dependsOn ?? [],
        ]
      );

      await client.query(
        `INSERT INTO outbox_events (sheet_id, event_type, payload)
         VALUES ($1, 'COLUMN_ADDED', $2::jsonb)`,
        [
          input.sheetId,
          JSON.stringify({
            columnId,
            displayName: input.displayName,
            dataType: input.dataType,
            esSlot: input.esSlot ?? null,
          }),
        ]
      );

      const r = rows[0];
      return {
        sheetId: r.sheet_id,
        columnId: r.column_id,
        displayName: r.display_name,
        dataType: r.data_type,
        position: r.position,
        esSlot: r.es_slot,
        enricherType: r.enricher_type,
        dependsOn: r.depends_on ?? [],
        createdAt: r.created_at.toISOString(),
      };
    });
  }

  /** O(1) rename: updates 1 metadata row; zero JSONB rows touched! */
  async renameColumn(
    sheetId: string,
    columnId: string,
    newDisplayName: string
  ): Promise<void> {
    await this.pool.query(
      `UPDATE sheet_columns
       SET display_name = $3
       WHERE sheet_id = $1 AND column_id = $2`,
      [sheetId, columnId, newDisplayName]
    );
  }

  /** O(1) reorder using LexoRank midpoint between `prevPosition` and `nextPosition`. */
  async reorderColumn(
    sheetId: string,
    columnId: string,
    prevPosition: string | null,
    nextPosition: string | null
  ): Promise<string> {
    const newPos = midpointRank(prevPosition, nextPosition);
    await this.pool.query(
      `UPDATE sheet_columns
       SET position = $3
       WHERE sheet_id = $1 AND column_id = $2`,
      [sheetId, columnId, newPos]
    );
    return newPos;
  }

  /**
   * Edge Cases #6 & #7:
   * - Concurrent edits on different columns of the same row use atomic `cells || $patch::jsonb`.
   * - Any dependent enriched columns (`depends_on @> ARRAY[editedCol]`) are marked `STALE`
   *   in the same transaction and returned so the caller can enqueue a P1 re-enrich job.
   * - Writes a Transactional Outbox event in the same ACID commit.
   */
  async patchRowCells(
    sheetId: string,
    rowId: string,
    cellPatch: Record<string, CellValue>
  ): Promise<{ version: number; staleColumnIds: string[] }> {
    return this.withTransaction(async (client) => {
      const editedKeys = Object.keys(cellPatch);

      // Find any enriched columns that depend on one of the edited input columns
      const depRes = await client.query(
        `SELECT column_id FROM sheet_columns
         WHERE sheet_id = $1 AND depends_on && $2::text[]`,
        [sheetId, editedKeys]
      );
      const staleColumnIds: string[] = depRes.rows.map((r) => r.column_id);

      const statePatch: Record<string, CellState> = {};
      for (const colId of staleColumnIds) {
        statePatch[colId] = 'STALE';
      }

      // Bump monotonic sheet version for WebSocket /deltas?since_version=X catch-up
      const verRes = await client.query(
        `UPDATE sheets
         SET version = version + 1, updated_at = NOW()
         WHERE sheet_id = $1
         RETURNING version`,
        [sheetId]
      );
      const newVersion = Number(verRes.rows[0].version);

      // Atomic JSONB merge (`||`) prevents lost updates when two users edit different columns concurrently
      await client.query(
        `UPDATE sheet_rows
         SET cells = cells || $3::jsonb,
             cell_states = cell_states || $4::jsonb,
             version = $5,
             updated_at = NOW()
         WHERE sheet_id = $1 AND row_id = $2`,
        [
          sheetId,
          rowId,
          JSON.stringify(cellPatch),
          JSON.stringify(statePatch),
          newVersion,
        ]
      );

      await client.query(
        `INSERT INTO outbox_events (sheet_id, row_id, event_type, payload)
         VALUES ($1, $2, 'ROW_UPDATED', $3::jsonb)`,
        [
          sheetId,
          rowId,
          JSON.stringify({
            sheetId,
            rowId,
            cells: cellPatch,
            cellStates: statePatch,
            version: newVersion,
          }),
        ]
      );

      return { version: newVersion, staleColumnIds };
    });
  }

  /**
   * Idempotent enrichment write (Edge Cases #1, #3, #9):
   * - Skips if cell_states->>columnId is ALREADY 'DONE' or 'RESTRICTED' (e.g. P0 beat P2).
   * - Charges credits via `credit_ledger ON CONFLICT DO NOTHING` (0 double-charges on crash/replay).
   * - DNC/GDPR rows pass state='RESTRICTED' with creditsToCharge=0.
   */
  async upsertEnrichedCell(
    input: EnrichCellInput
  ): Promise<{ applied: boolean; version: number | null }> {
    return this.withTransaction(async (client) => {
      // Lock only this row briefly to check idempotent state
      const rowRes = await client.query(
        `SELECT cell_states, dnc_flag FROM sheet_rows
         WHERE sheet_id = $1 AND row_id = $2
         FOR UPDATE`,
        [input.sheetId, input.rowId]
      );
      if (rowRes.rows.length === 0) {
        return { applied: false, version: null };
      }

      const currentState = rowRes.rows[0].cell_states?.[input.columnId];
      if (currentState === 'DONE' || currentState === 'RESTRICTED') {
        return { applied: false, version: null };
      }

      const effectiveState: CellState = rowRes.rows[0].dnc_flag
        ? 'RESTRICTED'
        : input.state;
      const effectiveCredits =
        effectiveState === 'RESTRICTED' ? 0 : input.creditsToCharge;
      const effectiveValue = effectiveState === 'RESTRICTED' ? null : input.value;

      // Idempotent credit deduction: primary key prevents double billing even if retried
      if (effectiveCredits > 0) {
        const idempotencyKey = `${input.jobId}:${input.sheetId}:${input.rowId}:${input.columnId}`;
        await client.query(
          `INSERT INTO credit_ledger
             (idempotency_key, tenant_id, sheet_id, row_id, column_id, credits_charged)
           VALUES ($1, $2, $3, $4, $5, $6)
           ON CONFLICT (idempotency_key) DO NOTHING`,
          [
            idempotencyKey,
            input.tenantId,
            input.sheetId,
            input.rowId,
            input.columnId,
            effectiveCredits,
          ]
        );
      }

      const verRes = await client.query(
        `UPDATE sheets
         SET version = version + 1, updated_at = NOW()
         WHERE sheet_id = $1
         RETURNING version`,
        [input.sheetId]
      );
      const newVersion = Number(verRes.rows[0].version);

      const cellPatch = { [input.columnId]: effectiveValue };
      const statePatch = { [input.columnId]: effectiveState };

      await client.query(
        `UPDATE sheet_rows
         SET cells = cells || $3::jsonb,
             cell_states = cell_states || $4::jsonb,
             version = $5,
             updated_at = NOW()
         WHERE sheet_id = $1 AND row_id = $2`,
        [
          input.sheetId,
          input.rowId,
          JSON.stringify(cellPatch),
          JSON.stringify(statePatch),
          newVersion,
        ]
      );

      await client.query(
        `INSERT INTO outbox_events (sheet_id, row_id, event_type, payload)
         VALUES ($1, $2, 'CELL_ENRICHED', $3::jsonb)`,
        [
          input.sheetId,
          input.rowId,
          JSON.stringify({
            sheetId: input.sheetId,
            rowId: input.rowId,
            columnId: input.columnId,
            value: effectiveValue,
            state: effectiveState,
            version: newVersion,
          }),
        ]
      );

      return { applied: true, version: newVersion };
    });
  }

  private async withTransaction<T>(
    fn: (client: PoolClient) => Promise<T>
  ): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
}
