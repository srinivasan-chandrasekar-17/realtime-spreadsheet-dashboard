# Benchmarks & System Measurements

All measurements are recorded locally on:
- **Hardware:** MacBook Pro (Apple M1 Pro, 8 cores, 16 GB RAM)
- **Runtime:** Node.js v21.6.1, Docker 28.1.1

---

## Step 1: Infrastructure Baseline (Docker Containers & Topics)

| Service | Image | Memory Limit | Measured Idle RAM | Port |
| --- | --- | --- | --- | --- |
| PostgreSQL 16 | `postgres:16-alpine` | 1 GB | _pending verification_ | `5432` |
| Redis 7 | `redis:7-alpine` | 640 MB (`512mb` maxmemory) | _pending verification_ | `6379` |
| Elasticsearch 8 | `elasticsearch:8.15.0` | 2 GB (`-Xms1g -Xmx1g`) | _pending verification_ | `9200` |
| Redpanda | `redpanda:v24.2.7` | 768 MB (`512M` engine) | _pending verification_ | `19092` |
| Redpanda Console | `console:v2.7.2` | 256 MB | _pending verification_ | `8080` |

> Run `docker stats --no-stream` after `docker compose up -d` to fill in the real measured idle RAM on this machine.

---

## Step 2: PostgreSQL 200k-Row `COPY` Seeder
_Pending Step 2._

## Step 3: PostgreSQL vs. Elasticsearch Search & Deep Pagination
_Pending Step 3._
