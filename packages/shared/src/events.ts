import type { EnricherType } from './types.js';

export type JobControlState = 'RUNNING' | 'PAUSED' | 'CANCELLED';

/**
 * P0 Fast-Lane message (`zi.enrich.p0.viewport`):
 * Triggered when the user opens a sheet or scroll-jumps to row 110,000 mid-backfill.
 * `expiresAt` drops stale scroll jumps if the user already scrolled past.
 */
export interface EnrichViewportMessage {
  jobId: string;
  tenantId: string;
  sheetId: string;
  columnId: string;
  enricherType: EnricherType;
  startIndex: number;
  endIndex: number;
  expiresAt: number; // Unix epoch ms
}

/**
 * P1 Interactive message (`zi.enrich.p1.interactive`):
 * Triggered when a user edits an input column (`depends_on`) or re-enriches selected rows.
 */
export interface EnrichInteractiveMessage {
  jobId: string;
  tenantId: string;
  sheetId: string;
  rowIds: string[];
  columnId: string;
  enricherType: EnricherType;
}

/**
 * P2 Bulk message (`zi.enrich.p2.bulk`):
 * 1 bucket = 1,000 rows (`bucketId` 0..199), Kafka key = `${sheetId}:${bucketId}`.
 */
export interface EnrichBucketMessage {
  jobId: string;
  tenantId: string;
  sheetId: string;
  bucketId: number;
  columnId: string;
  enricherType: EnricherType;
  attempt: number;
}

/**
 * Dead Letter Queue envelope (`enrich.dlq`):
 * Carries exponential backoff metadata so failed buckets can be inspected or replayed safely.
 */
export interface DlqMessage {
  sourceTopic: string;
  payload: EnrichViewportMessage | EnrichInteractiveMessage | EnrichBucketMessage;
  reason: string;
  attempt: number;
  nextRetryAt: number;
  failedAt: number;
}
