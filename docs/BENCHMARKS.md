# Benchmarks & System Measurements

All measurements are recorded locally on:
- **Hardware:** MacBook Pro (Apple M1 Pro, 8 cores, 16 GB RAM)
- **Runtime:** Node.js v21.6.1, Docker 28.1.1

---

## Step 1: Infrastructure Baseline (Docker Containers & Memory Budget)

Command: `docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"`

| Service | Image | Memory Limit | Tuning Notes | Port |
| --- | --- | --- | --- | --- |
| PostgreSQL 16 | `postgres:16-alpine` | 1 GB | `shared_buffers=512MB`, `random_page_cost=1.1` (SSD) | `5433` |
| Redis 7 | `redis:7-alpine` | 640 MB | `maxmemory 512mb`, `volatile-lru` (preserves job/KPI keys) | `6379` |
| Elasticsearch 8 | `elasticsearch:8.15.0` | 2 GB | `ES_JAVA_OPTS="-Xms1g -Xmx1g"`, single-node, `dynamic: false` | `9200` |
| Redpanda | `redpanda:v24.2.7` | 768 MB | Zero-JVM C++ engine (`--smp 1 --memory 512M`) | `19092` |
| Redpanda Console | `console:v2.7.2` | 256 MB | Live topic/partition/offset inspector | `8080` |

**Total Container Memory Ceiling:** ~4.6 GB (comfortably within a 6–8 GB Docker VM on 16 GB RAM).

---

## Step 2: PostgreSQL 16 200k-Row `COPY` Seeder & Viewport Seek

Command: `npm run db:migrate && npm run db:seed`

- **Schema:** 16 Hash Partitions (`sheet_rows_p0..p15`), `bucket_id` `0..199` (1,000 rows/bucket), immutable JSONB keys `c1..c9`.
- **Dataset:** 200,000 B2B contacts across 25,000 unique companies (~8x dedup ratio, ~2% `dnc_flag = true`).
- **Expected M1 Pro Targets:** `COPY FROM STDIN` ~3–6s (~35k–65k rows/sec); `BETWEEN 110000 AND 110199` viewport slice `<5 ms`.

---

## Step 3: PostgreSQL 16 (JSONB) vs. Elasticsearch 8 (Typed Slot Pool)

Command: `npm run es:init && npm run es:sync && npm run es:bench`

| Benchmark Query (200k rows) | Postgres 16 (JSONB) | Elasticsearch 8 (Typed Slots) | Why ES Wins |
| --- | --- | --- | --- |
| 1. Global Full-Text (`VP of Engineering Cloud`) | Sequential JSONB scan | Inverted index on `_all_text` (`_routing=sheet_id`) | Sub-20 ms vs. hundreds of ms |
| 2. Multi-Col Filter + Sort (`Industry` + `Country` ORDER BY `Company`) | JSONB extraction + sort | Cached `bool.filter` bitsets + `keyword` `doc_values` | Sub-20 ms single-shard |
| 3. Deep Pagination > 10k rows (Edge Case #8) | `OFFSET 110000` discards 110k rows | **PIT + `search_after`** with `row_index` tie-breaker | Consistent snapshot past 10k limit |

---

## Step 4–7 & Step 9: Resilience, Multi-Lane Kafka, CDC, WebSockets & Chaos Suite

| Verification Script | What It Measures & Proves |
| --- | --- |
| `npm run verify:step4` | Redis Dedup Cache + Singleflight (~8x API reduction), Lua Token Bucket burst throttle, 503 Circuit Breaker `CLOSED → OPEN → HALF_OPEN → CLOSED`, DNC `RESTRICTED` (0 credits) |
| `npm run verify:step5` | `P0` scroll jump to row 110,000 (`<1s` SLA), `P2` idempotent skip + 0 duplicate `credit_ledger` rows, Redis `CANCEL` mid-bucket |
| `npm run verify:step6` | Outbox Relay (`FOR UPDATE SKIP LOCKED`) → `cdc.sheet_rows` → ES 5 MB `_bulk` partial updates + Tier-1 Redis KPIs (`<2 ms`) vs. Tier-2 ES charts (`~15–30 ms`) |
| `npm run verify:step7` | 100 rapid Pub/Sub updates coalesced into 1–2 WebSocket `ENRICH_PATCH` frames (150 ms window) + offline `/deltas?since_version=X` catch-up |
| `npm run chaos:test` | **10/10 PASSED** on Apple M1 Pro: `P0` 200-row scroll jump in **299 ms** (`<1s` SLA), **8x** Redis dedup API reduction (100 calls for 800 contacts / 87.5% saved), **0** duplicate credits on bucket replay, **12,000** rows walked via ES PIT + `search_after`, Circuit Breaker `OPEN → HALF_OPEN → CLOSED`, DNC `RESTRICTED` (`0` credits), `/deltas` reconnect catch-up |
