import type { LiveCellPatchEvent, SheetKpiSummary } from './analytics.js';
import type { EnricherType } from './types.js';

export type WsClientMessage =
  | { type: 'SUBSCRIBE'; sheetId: string }
  | {
      type: 'VIEWPORT_JUMP';
      sheetId: string;
      startIndex: number;
      endIndex: number;
      jobId?: string;
      columnId?: string;
      enricherType?: EnricherType;
    }
  | { type: 'PING' };

export type WsServerMessage =
  | {
      type: 'ENRICH_PATCH';
      sheetId: string;
      patches: LiveCellPatchEvent[];
      latestVersion: number;
      sentAt: number;
    }
  | {
      type: 'KPI_TICK';
      sheetId: string;
      kpis: SheetKpiSummary;
    }
  | { type: 'SUBSCRIBED'; sheetId: string }
  | { type: 'PONG'; ts: number };
