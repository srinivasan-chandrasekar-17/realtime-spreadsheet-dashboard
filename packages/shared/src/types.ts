import type { CellState } from './index.js';

export type ColumnDataType = 'string' | 'number' | 'date' | 'boolean';

export type EnricherType =
  | 'annual_revenue'
  | 'employee_count'
  | 'tech_stack'
  | 'direct_phone';

export type CellValue = string | number | boolean | null;

export interface Sheet {
  sheetId: string;
  tenantId: string;
  name: string;
  rowCount: number;
  nextColSeq: number;
  version: number;
  createdAt: string;
  updatedAt: string;
}

export interface SheetColumn {
  sheetId: string;
  columnId: string; // Immutable internal key: c1, c2, ..., cN
  displayName: string;
  dataType: ColumnDataType;
  position: string; // LexoRank / Fractional Indexing string (e.g. "a0", "a0V", "a1")
  esSlot: string | null; // Typed ES slot (e.g. s_01, n_01, d_01, b_01)
  enricherType: EnricherType | null;
  dependsOn: string[]; // Input columnIds; editing them marks this column STALE
  createdAt: string;
}

export interface SheetRow {
  sheetId: string;
  rowId: string;
  rowIndex: number;
  bucketId: number; // 0..199 (1,000 rows per bucket)
  cells: Record<string, CellValue>;
  cellStates: Record<string, CellState>;
  dncFlag: boolean;
  version: number;
  updatedAt: string;
}

export interface OutboxEvent {
  eventId: number;
  sheetId: string;
  rowId: string | null;
  eventType: 'ROW_UPDATED' | 'CELL_ENRICHED' | 'COLUMN_ADDED' | 'COLUMN_RENAMED';
  payload: Record<string, unknown>;
  published: boolean;
  createdAt: string;
}
