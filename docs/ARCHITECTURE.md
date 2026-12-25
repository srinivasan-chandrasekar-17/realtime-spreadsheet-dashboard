# System Architecture & Interview Study Guide

This document explains **how** and **why** every component of the **Real-Time 200k-Row Live B2B Spreadsheet & Analytics Dashboard** is designed, mapped directly to the codebase.

---

## 1. High-Level Architecture (HLD)

```mermaid
flowchart LR
  subgraph Browser["Browser (React + Vite)"]
    GDG["Glide Data Grid\n(HTML5 Canvas, 60 FPS)"]
    LRU["200-Row LRU Cache\n(max 25 blocks = <10MB)"]
    EC["Apache ECharts\n(Tier-1 KPIs + Tier-2 Charts)"]
    WSC["WS Observer Store\n(Auto-reconnect + /deltas)"]
  end

  subgraph API["Fastify API + WS Gateway (apps/api)"]
    REST["REST Routes\n(CQRS Read/Write)"]
    WSG["WebSocket Gateway\n(150ms ENRICH_PATCH Batcher)"]
    EST["EsSlotQueryTranslator\n(Adapter Pattern)"]
    DASH["2-Tier Dashboard Service"]
  end

  subgraph Data["Core Storage & Bus (Docker, ~4.6 GB cap)"]
    PG[("PostgreSQL 16\n16 Hash Partitions\nJSONB + Outbox + Credits")]
    RD[("Redis 7 (volatile-lru)\nPub/Sub + Dedup Cache\nLua Token Bucket + KPIs + JobCtrl")]
    ES[("Elasticsearch 8 (1GB Heap)\nTyped Slot Pool (dynamic:false)\n_routing=sheet_id + PIT")]
    RP[["Redpanda (Zero-JVM Kafka)\np0.viewport | p1.interactive\np2.bulk | cdc.sheet_rows | dlq"]]
  end

  subgraph Workers["Async Workers & CDC (apps/workers)"]
    P0["P0 Fast-Lane Worker\n(<1s SLA, expires_at drop)"]
    P1["P1 Interactive Worker\n(depends_on STALE re-enrich)"]
    P2["P2 Bulk Worker\n(manual commit, 1 bucket=1k rows)"]
    RES["Circuit Breaker + Lua TB\n+ Redis Dedup + Singleflight"]
    MOCK["Mock B2B Data Graph\n(Deterministic, Fault Injection)"]
    OB["Outbox Relay\n(FOR UPDATE SKIP LOCKED)"]
    CDC["CDC Consumer\n(ES 5MB _bulk + Redis KPIs)"]
  end

  GDG <--> LRU
  LRU <--> REST
  WSC <--> WSG
  EC <--> DASH

  REST --> PG
  REST --> EST --> ES
  REST --> RP
  DASH --> RD
  DASH --> ES

  RP --> P0 & P1 & P2
  P0 & P1 & P2 --> RES --> MOCK
  P0 & P1 & P2 --> PG

  PG --> OB --> RP --> CDC
  CDC --> ES
  CDC --> RD
  RD -- "Pub/Sub sheet:updates:*" --> WSG
```

---

## 2. Millisecond-by-Millisecond Walkthrough: "Add `Annual Revenue` & Jump to Row 110,000"

1. **Zero-Migration Column Creation (`t = 0 ms`):**
   - `POST /api/sheets/:id/columns` increments `sheets.next_col_seq` → mints immutable key `c10`, allocates free numeric ES slot `n_01`, and assigns a **LexoRank** `position`. Zero `ALTER TABLE`!
2. **Dual-Lane Dispatch (`t = 15 ms`):**
   - `POST /api/sheets/:id/enrich` sets Redis `job:state:${jobId} = RUNNING` (no TTL), fires rows `0..199` to **`zi.enrich.p0.viewport`**, and fans out 200 bucket messages (`bucketId: 0..199`, keyed by `sheet_id:bucket_id`) across **`zi.enrich.p2.bulk`**'s 8 partitions.
3. **User Scroll-Jumps to Row 110,000 (`t = 300 ms`):**
   - Browser `RowLruCache` fetches rows `110,000..110,199` via Postgres `WHERE row_index BETWEEN 110000 AND 110199` (O(log N) B-tree seek, ~3 ms).
   - Browser WS sends `VIEWPORT_JUMP` → API enqueues `zi.enrich.p0.viewport` with `expiresAt = now + 5000ms`.
   - Dedicated `P0` worker picks it up immediately (**zero head-of-line blocking** behind `P2`), checks **Redis B2B Dedup Cache + Singleflight** (cutting upstream API calls 5–8x), acquires a **Redis Lua Token Bucket** token on misses, calls `MockB2bGraphClient` through the **Circuit Breaker**, and commits `cells || $patch` + `credit_ledger (ON CONFLICT DO NOTHING)` + `outbox_events` in **1 ACID Postgres transaction**.
4. **Live Streaming to Canvas & Dashboard (`t = 450–650 ms`):**
   - `OutboxRelay` polls `outbox_events WHERE published = FALSE FOR UPDATE SKIP LOCKED` → publishes to `cdc.sheet_rows`.
   - `CdcConsumer` batches ES `_bulk` partial updates (`n_01`), increments O(1) **Tier-1 Redis KPIs** (`HINCRBY`/`HINCRBYFLOAT`), and publishes to Redis Pub/Sub `sheet:updates:${sheetId}`.
   - `WsGateway` coalesces all updates over **150 ms** into one `ENRICH_PATCH` frame → Browser patches `RowLruCache` and calls `gridRef.updateCells()` (Canvas repaint, 60 FPS!).
5. **Idempotent Backfill (`t = 3000+ ms`):**
   - When `P2` later reaches bucket `110`, it sees `cell_states['c10'] === 'DONE'` on rows `110,000..110,199` and **skips them** — 0 wasted API calls and 0 double-charged credits!

---

## 3. SOLID & Design Patterns Reference

| Pattern | Layer | Where in Code | Why We Used It |
| --- | --- | --- | --- |
| **CQRS** | HLD | `SheetReadRepo` vs `SheetWriteRepo` + ES Read Model | Separates high-frequency ACID JSONB writes from sub-100ms ES search & O(1) Redis KPI reads. |
| **Multi-Lane Priority Queue** | HLD | `apps/workers/src/kafka/enrich-workers.ts` | Prevents 200k bulk rows from head-of-line blocking 200 visible viewport rows (`<1s` SLA). |
| **Transactional Outbox / CDC** | HLD | `outbox_events` + `OutboxRelay` + `CdcConsumer` | Eliminates Postgres ↔ Elasticsearch dual-write drift if a crash occurs after `COMMIT`. |
| **Idempotent Consumer** | HLD | `WorkerRowStore.upsertEnrichedCell` + `credit_ledger` | Safe worker crashes/replays and `P0`/`P2` races with zero double-charged credits. |
| **Cache-Aside + Singleflight** | HLD | `apps/workers/src/cache/b2b-dedup-cache.ts` | Coalesces concurrent misses + caches by `zi_company_id` with TTL (`volatile-lru` safe) for 5–8x API savings. |
| **Lua Token Bucket** | HLD | `apps/workers/src/resilience/redis-token-bucket.ts` | Atomic single-thread per-tenant rate limiting across concurrent worker processes. |
| **Circuit Breaker** | HLD | `apps/workers/src/resilience/circuit-breaker.ts` | Protects downstream provider on 503/429 outages (`CLOSED → OPEN → HALF_OPEN → CLOSED`). |
| **Strategy + Factory (SOLID)** | LLD | `apps/workers/src/enrichers/column-enricher.ts` | Open/Closed Principle: add new enrichment columns without editing worker orchestration. |
| **Repository (SOLID)** | LLD | `apps/api/src/repositories/` | Encapsulates partitioned Postgres SQL, LexoRank, and JSONB merges behind clean interfaces. |
| **Adapter (SOLID)** | LLD | `apps/api/src/search/es-slot-query-translator.ts` | Translates logical `c1..cN` spreadsheet queries into Typed ES Slots (`s_01`, `n_01`, `overflow`) + PIT/`search_after`. |
| **Observer (SOLID)** | LLD | `apps/api/src/ws/ws-gateway.ts` & `apps/web/src/store/ws-client.ts` | Decouples live Redis Pub/Sub streams from Canvas grid & ECharts dashboard subscribers. |
| **Optimistic UI + Rollback** | LLD | `RowLruCache.optimisticEdit` + `SpreadsheetGrid.onCellEdited` | 0 ms perceived inline edit latency with automatic rollback if `PATCH` fails. |

---

## 4. All 10 Edge Cases (Verified by `npm run chaos:test`)

1. **Scroll jump to row 110,000 mid-backfill:** `P0` enriches in `<1s` via isolated consumer group; `P2` skips via `cell_states === 'DONE'`.
2. **Downstream 503 outage / 429 burst:** Circuit Breaker trips `OPEN`, fast-fails, routes failed buckets to `enrich.dlq` with exponential backoff, and recovers via single `HALF_OPEN` probe.
3. **Kill/replay `P2` worker mid-bucket:** `autoCommit: false` + manual commit after bucket completion + `credit_ledger(idempotency_key PRIMARY KEY)` guarantees **0 double-charged credits**.
4. **Duplicate companies across 200k contacts (~25k unique):** Redis dedup cache (`zi:company:profile:${id}`) + Singleflight cuts API calls **5–8x**.
5. **Pause / Resume / Cancel mid-200k job:** Persistent Redis key `job:state:${jobId}` (no TTL → immune to `volatile-lru`) checked every 25 rows inside `P2`.
6. **Concurrent edits on different columns of the same row:** Atomic Postgres `cells = cells || $patch::jsonb` merge prevents lost updates.
7. **Edit old input column (`c1`):** `depends_on` marks dependent enriched columns `STALE` in the same ACID transaction and auto-enqueues `P1` interactive re-enrich.
8. **Deep ES pagination past row 10,000:** Uses Point in Time (`/_pit?keep_alive=2m&routing=sheet_id`) + `search_after` with deterministic `row_index` tie-breaker.
9. **DNC / GDPR opt-out (`dnc_flag = true`):** `DirectPhoneEnricher` short-circuits immediately with `state = 'RESTRICTED'`, `0` credits charged, and `0` API calls.
10. **WebSocket disconnect & reconnect:** Client tracks `lastVersion` and calls `GET /api/sheets/:id/deltas?since_version=X` on reconnect (or invalidates LRU cache if gap > 2,000 rows).
