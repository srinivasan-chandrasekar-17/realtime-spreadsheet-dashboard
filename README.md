# Real-Time 200k-Row Live B2B Spreadsheet & Analytics Dashboard

A production-grade, end-to-end **200,000-row live B2B spreadsheet & real-time analytics platform** (similar to Google Sheets + Airtable + Clay, powered by a deterministic B2B Data Graph — **no LLM required**), engineered and tuned to run smoothly on a **16 GB Apple M1 Pro MacBook Pro**.

## Core Capabilities
- **60 FPS 200,000-Row Canvas Grid:** React + **Glide Data Grid** (HTML5 Canvas) + 200-row **LRU block cache** (`<10 MB` browser RAM).
- **Dynamic Columns with Zero `ALTER TABLE`:** Immutable JSONB keys (`c1..cN`) + **Fractional Indexing / LexoRank** O(1) reordering.
- **Live Multi-Lane Priority Enrichment:** Add a new column (`Annual Revenue`, `Employee Count`, `Tech Stack`, `Direct Phone`) and stream live updates via **Redpanda** (`P0` `<1s` viewport fast lane, `P1` interactive `depends_on` re-enrich, `P2` 200-bucket bulk backfill, `DLQ`).
- **Sub-100ms Search, Filter & Deep Pagination:** **Elasticsearch 8** with `dynamic: false`, **Typed Slot Pooling** (`s_01..n_01..d_01..b_01` + `_all_text` + `overflow: flattened`), `_routing=sheet_id`, and **Point in Time (PIT) + `search_after`** beyond 10,000 rows.
- **2-Tier Real-Time Analytics:** **Tier-1** O(1) `<2 ms` KPI cards from Redis + **Tier-2** grouped **Apache ECharts** charts from Elasticsearch `doc_values`.
- **10/10 Production Edge Cases Verified:** Automated chaos suite (`npm run chaos:test`).

---

## Architecture & Deep-Dive Docs
- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — Full HLD + LLD study guide, Mermaid system diagrams, SOLID patterns, and millisecond-by-millisecond walkthrough of all 10 edge cases.
- **[docs/BENCHMARKS.md](docs/BENCHMARKS.md)** — Local M1 Pro benchmark commands and measured numbers across Postgres, Elasticsearch, Redis, Redpanda, and WebSockets.

---

## Quickstart (Run Locally on 16 GB MacBook Pro)

### 1. Start Infrastructure (Postgres 16, Redis 7, Elasticsearch 8, Redpanda + Console)
```bash
cp .env.example .env
docker compose up -d
npm run topics:init
```
- **Redpanda Console:** http://localhost:8080

### 2. Install Dependencies, Migrate & Seed 200,000 B2B Rows
```bash
npm install
npm run typecheck
npm run db:migrate
npm run db:seed       # Streams 200k rows (~25k unique companies) via Postgres COPY
npm run es:init       # Creates sheet_rows_v1 Typed Slot Pool index
npm run es:sync       # Bulk indexes 200k rows into ES in ~5 MB batches
```

### 3. Run the Full-Stack App (3 Terminals)
```bash
# Terminal 1 — Fastify REST API + WebSocket Gateway (port 3001)
npm run api:dev

# Terminal 2 — P0/P1/P2 Enrichment Workers + Outbox CDC Relay + ES/KPI Consumer
npm run workers:dev

# Terminal 3 — React + Glide Data Grid + Apache ECharts UI (port 5173)
npm run web:dev
```
Open **http://localhost:5173** in Chrome!

### 4. Try Live Demo Flows in the UI
1. **Scroll all 200,000 rows** at 60 FPS (watch the 200-row LRU blocks load lazily).
2. Click **`+ Add & Enrich Column (200k)`** (e.g., `Annual Revenue`) → watch live green enriched values stream in every 150 ms while Tier-1 Redis KPIs tick up!
3. Click **`Jump to Row 110,000 (P0)`** mid-backfill → watch `P0` Fast Lane enrich rows `110,000–110,199` in `<1s` while `P2` runs in the background!
4. Click **`Pause` / `Resume` / `Cancel`** to control the 200k job live via Redis.
5. Try **`Direct Phone (DNC-aware)`** → see `🔒 RESTRICTED (DNC)` cells charged **0 credits**.
6. Edit any cell inline (Optimistic UI + rollback) or search `"VP of Engineering Cloud"` in `<50 ms`.

### 5. Run the 10-Edge-Case Chaos Suite & Benchmarks
```bash
npm run es:bench      # Postgres 16 JSONB vs. Elasticsearch 8 Typed Slots
npm run chaos:test    # Verifies all 10 production edge cases end-to-end
```

---

## Monorepo Layout
```text
├── apps/
│   ├── api/         # Fastify REST API, CQRS Repos, ES Translator, 2-Tier Dashboard, WS Gateway
│   ├── workers/     # P0/P1/P2 Kafka Workers, Circuit Breaker, Lua Token Bucket, Dedup Cache, Outbox CDC
│   └── web/         # React + Vite + Glide Data Grid (Canvas + LRU Cache) + Apache ECharts
├── packages/
│   └── shared/      # Shared TypeScript contracts (types, LexoRank, search, Kafka events, WS protocol)
├── infra/           # Tuned Postgres 16 config, SQL migrations, ES8 Typed Slot mapping
├── scripts/         # 200k COPY seeder, ES sync/benchmark, step verifiers, 10-case chaos suite
└── docs/            # ARCHITECTURE.md & BENCHMARKS.md
```
