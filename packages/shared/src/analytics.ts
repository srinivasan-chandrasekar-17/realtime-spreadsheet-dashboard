import type { CellState } from './index.js';
import type { CellValue } from './types.js';

export interface CdcRowEvent {
  eventId: number;
  sheetId: string;
  rowId: string | null;
  eventType: 'ROW_UPDATED' | 'CELL_ENRICHED' | 'COLUMN_ADDED' | 'COLUMN_RENAMED';
  payload: Record<string, unknown>;
  createdAt: string;
}

/**
 * Compact patch event published to Redis Pub/Sub (`sheet:updates:${sheetId}`).
 * Consumed by Step 7's WebSocket Gateway and coalesced into 150ms ENRICH_PATCH frames.
 */
export interface LiveCellPatchEvent {
  sheetId: string;
  rowId: string;
  cells: Record<string, CellValue>;
  cellStates: Record<string, CellState>;
  version: number;
}

/** Tier-1 Live KPI Cards served in O(1) (<2ms) directly from Redis hashes. */
export interface SheetKpiSummary {
  sheetId: string;
  totalRows: number;
  enrichedCells: number;
  restrictedCells: number;
  totalRevenue: number;
  completionPct: number;
  currentVersion: number;
  latencyMs: number;
}

export interface GroupMetricBucket {
  key: string;
  docCount: number;
  sumRevenue: number;
  avgRevenue: number;
}

/** Tier-2 Grouped Charts served in ~10-30ms from Elasticsearch columnar doc_values. */
export interface DashboardChartsResponse {
  sheetId: string;
  byIndustry: GroupMetricBucket[];
  byCountry: GroupMetricBucket[];
  esTookMs: number;
  latencyMs: number;
}
