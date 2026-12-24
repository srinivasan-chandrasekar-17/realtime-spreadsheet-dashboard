-- =============================================================================
-- Step 2: PostgreSQL 16 Partitioned JSONB Schema (Source of Truth)
-- =============================================================================
-- Design Goals:
-- 1. Zero ALTER TABLE migrations when users add, rename, or reorder columns.
-- 2. 16 Hash Partitions on sheet_rows(sheet_id) to bound B-tree index size and vacuum cost.
-- 3. bucket_id (0..199, 1,000 rows each) aligns Postgres storage with Kafka P2 bulk partitions.
-- 4. Transactional Outbox (outbox_events) guarantees Postgres <-> Elasticsearch consistency.
-- 5. Idempotent credit_ledger prevents double-charging when workers crash & replay.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Sheets metadata (monotonic version powers WebSocket /deltas?since_version=X catch-up)
CREATE TABLE IF NOT EXISTS sheets (
  sheet_id      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id     TEXT NOT NULL,
  name          TEXT NOT NULL,
  row_count     INT NOT NULL DEFAULT 0,
  next_col_seq  INT NOT NULL DEFAULT 1,
  version       BIGINT NOT NULL DEFAULT 1,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Dynamic Column Metadata (Zero ALTER TABLE!)
-- WHY immutable column_id ('c1', 'c2', ...)?
-- Renaming a column updates 1 row here instead of rewriting 200,000 JSONB objects in sheet_rows.
-- WHY Fractional Indexing / LexoRank in `position`?
-- Reordering a column between 'a0' and 'a1' sets position='a0V' in O(1) without shifting other columns.
CREATE TABLE IF NOT EXISTS sheet_columns (
  sheet_id      UUID NOT NULL REFERENCES sheets(sheet_id) ON DELETE CASCADE,
  column_id     TEXT NOT NULL,
  display_name  TEXT NOT NULL,
  data_type     TEXT NOT NULL CHECK (data_type IN ('string', 'number', 'date', 'boolean')),
  position      TEXT NOT NULL,
  es_slot       TEXT,
  enricher_type TEXT,
  depends_on    TEXT[] NOT NULL DEFAULT '{}',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (sheet_id, column_id)
);

CREATE INDEX IF NOT EXISTS idx_sheet_columns_order
  ON sheet_columns (sheet_id, position);

-- 3. Partitioned Sheet Rows (16 Hash Partitions by sheet_id)
-- WHY bucket_id = FLOOR(row_index / 1000)?
-- A 200k-row sheet splits cleanly into 200 buckets (0..199) of 1,000 rows each.
-- P2 bulk workers process one bucket per Kafka message (keyed by sheet_id:bucket_id).
CREATE TABLE IF NOT EXISTS sheet_rows (
  sheet_id      UUID NOT NULL,
  row_id        UUID NOT NULL DEFAULT gen_random_uuid(),
  row_index     INT NOT NULL,
  bucket_id     SMALLINT NOT NULL,
  cells         JSONB NOT NULL DEFAULT '{}'::jsonb,
  cell_states   JSONB NOT NULL DEFAULT '{}'::jsonb,
  dnc_flag      BOOLEAN NOT NULL DEFAULT FALSE,
  version       BIGINT NOT NULL DEFAULT 1,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (sheet_id, row_id)
) PARTITION BY HASH (sheet_id);

-- Create all 16 hash partitions deterministically
DO $$
BEGIN
  FOR i IN 0..15 LOOP
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS sheet_rows_p%s PARTITION OF sheet_rows FOR VALUES WITH (MODULUS 16, REMAINDER %s);',
      i, i
    );
  END LOOP;
END $$;

-- O(log N) viewport slicing for 60 FPS virtual scroll (e.g. row_index BETWEEN 110000 AND 110199)
CREATE INDEX IF NOT EXISTS idx_sheet_rows_viewport
  ON sheet_rows (sheet_id, row_index);

-- Fast P2 bulk worker bucket reads (1,000 rows per bucket)
CREATE INDEX IF NOT EXISTS idx_sheet_rows_bucket
  ON sheet_rows (sheet_id, bucket_id, row_index);

-- Fast WebSocket reconnect catch-up (/deltas?since_version=X)
CREATE INDEX IF NOT EXISTS idx_sheet_rows_version
  ON sheet_rows (sheet_id, version);

-- 4. Transactional Outbox (written in the SAME ACID transaction as sheet_rows mutations)
-- WHY? Avoids dual-write inconsistency if Postgres commits and the process crashes before Kafka/ES.
CREATE TABLE IF NOT EXISTS outbox_events (
  event_id      BIGSERIAL PRIMARY KEY,
  sheet_id      UUID NOT NULL,
  row_id        UUID,
  event_type    TEXT NOT NULL,
  payload       JSONB NOT NULL,
  published     BOOLEAN NOT NULL DEFAULT FALSE,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index keeps outbox polling fast even after millions of published events
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
  ON outbox_events (event_id)
  WHERE published = FALSE;

-- 5. Idempotent Credit Ledger (Zero Double-Charging on Worker Crash/Replay)
-- idempotency_key format: "${jobId}:${sheetId}:${rowId}:${columnId}"
CREATE TABLE IF NOT EXISTS credit_ledger (
  idempotency_key TEXT PRIMARY KEY,
  tenant_id       TEXT NOT NULL,
  sheet_id        UUID NOT NULL,
  row_id          UUID NOT NULL,
  column_id       TEXT NOT NULL,
  credits_charged INT NOT NULL CHECK (credits_charged >= 0),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_credit_ledger_tenant
  ON credit_ledger (tenant_id, created_at DESC);
