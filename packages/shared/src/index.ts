/**
 * Single source of truth for Kafka/Redpanda topic names across apps/api and apps/workers.
 * Kept in @rsd/shared so producers and consumers never drift on topic strings.
 */
export const KAFKA_TOPICS = {
  ENRICH_P0_VIEWPORT: 'zi.enrich.p0.viewport',
  ENRICH_P1_INTERACTIVE: 'zi.enrich.p1.interactive',
  ENRICH_P2_BULK: 'zi.enrich.p2.bulk',
  CDC_SHEET_ROWS: 'cdc.sheet_rows',
  ENRICH_DLQ: 'enrich.dlq',
} as const;

export type KafkaTopic = (typeof KAFKA_TOPICS)[keyof typeof KAFKA_TOPICS];

/**
 * Cell lifecycle state stored per (row, column) for idempotent enrichment,
 * DNC/GDPR compliance (RESTRICTED = 0 credits), and dependency invalidation (STALE).
 */
export type CellState =
  | 'EMPTY'
  | 'QUEUED'
  | 'DONE'
  | 'STALE'
  | 'RESTRICTED'
  | 'FAILED';

export * from './types.js';
export * from './lexorank.js';
export * from './search.js';
export * from './events.js';
export * from './analytics.js';
export * from './ws.js';
