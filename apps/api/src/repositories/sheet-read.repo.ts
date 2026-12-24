import type { Pool } from 'pg';
import type {
  CellState,
  CellValue,
  ColumnDataType,
  EnricherType,
  Sheet,
  SheetColumn,
  SheetRow,
} from '@rsd/shared';

/**
 * CQRS Read Repository for sheets, dynamic columns, viewport slices, buckets, and version deltas.
 * Separated from SheetWriteRepo (SOLID: Single Responsibility + Interface Segregation).
 */
export class SheetReadRepo {
  constructor(private readonly pool: Pool) {}

  async getSheet(sheetId: string): Promise<Sheet | null> {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, tenant_id, name, row_count, next_col_seq, version, created_at, updated_at
       FROM sheets
       WHERE sheet_id = $1`,
      [sheetId]
    );
    if (rows.length === 0) return null;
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

  async listSheets(): Promise<Sheet[]> {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, tenant_id, name, row_count, next_col_seq, version, created_at, updated_at
       FROM sheets
       ORDER BY created_at DESC`
    );
    return rows.map((r) => ({
      sheetId: r.sheet_id,
      tenantId: r.tenant_id,
      name: r.name,
      rowCount: Number(r.row_count),
      nextColSeq: Number(r.next_col_seq),
      version: Number(r.version),
      createdAt: r.created_at.toISOString(),
      updatedAt: r.updated_at.toISOString(),
    }));
  }

  /** Ordered by LexoRank `position` so O(1) column reorders render in exact user order. */
  async getColumns(sheetId: string): Promise<SheetColumn[]> {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, column_id, display_name, data_type, position, es_slot, enricher_type, depends_on, created_at
       FROM sheet_columns
       WHERE sheet_id = $1
       ORDER BY position ASC`,
      [sheetId]
    );
    return rows.map((r) => ({
      sheetId: r.sheet_id,
      columnId: r.column_id,
      displayName: r.display_name,
      dataType: r.data_type as ColumnDataType,
      position: r.position,
      esSlot: r.es_slot,
      enricherType: r.enricher_type as EnricherType | null,
      dependsOn: r.depends_on ?? [],
      createdAt: r.created_at.toISOString(),
    }));
  }

  /**
   * O(log N) viewport slice using idx_sheet_rows_viewport (sheet_id, row_index).
   * WHY BETWEEN instead of OFFSET?
   * OFFSET 110000 scans and discards 110,000 rows; BETWEEN uses a direct B-tree range seek!
   */
  async getViewportRows(
    sheetId: string,
    startIndex: number,
    limit = 200
  ): Promise<SheetRow[]> {
    const endIndex = startIndex + limit - 1;
    const { rows } = await this.pool.query(
      `SELECT sheet_id, row_id, row_index, bucket_id, cells, cell_states, dnc_flag, version, updated_at
       FROM sheet_rows
       WHERE sheet_id = $1 AND row_index BETWEEN $2 AND $3
       ORDER BY row_index ASC`,
      [sheetId, startIndex, endIndex]
    );
    return rows.map(mapRow);
  }

  /** Reads a 1,000-row P2 bulk enrichment bucket using idx_sheet_rows_bucket. */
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
   * Edge Case #10: WebSocket disconnect & reconnect catch-up (/deltas?since_version=X).
   * Returns only rows mutated after the client's last observed sheet version.
   */
  async getDeltasSinceVersion(
    sheetId: string,
    sinceVersion: number,
    limit = 2000
  ): Promise<SheetRow[]> {
    const { rows } = await this.pool.query(
      `SELECT sheet_id, row_id, row_index, bucket_id, cells, cell_states, dnc_flag, version, updated_at
       FROM sheet_rows
       WHERE sheet_id = $1 AND version > $2
       ORDER BY version ASC
       LIMIT $3`,
      [sheetId, sinceVersion, limit]
    );
    return rows.map(mapRow);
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
