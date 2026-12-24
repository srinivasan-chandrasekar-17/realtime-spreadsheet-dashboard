#!/usr/bin/env bash
set -euo pipefail

# Idempotently creates the Multi-Lane Priority Queue, CDC, and DLQ topics in Redpanda.
# WHY separate topics instead of one topic with a priority header?
# Kafka partitions are strict FIFO logs: mixing 200k bulk rows with 200 visible viewport rows
# causes head-of-line blocking. Separate topics let us dedicate isolated consumer groups and SLAs.

echo "Waiting for Redpanda broker to be ready..."
until docker compose exec -T redpanda rpk cluster health | grep -q "Healthy:.*true"; do
  sleep 2
done

create_topic() {
  local name="$1"
  local partitions="$2"
  local retention_ms="$3"

  echo "Creating topic: ${name} (partitions=${partitions}, retention.ms=${retention_ms})"
  docker compose exec -T redpanda rpk topic create "${name}" \
    --partitions "${partitions}" \
    --replicas 1 \
    --topic-config "retention.ms=${retention_ms}" \
    || true # idempotent: ignore if topic already exists
}

# P0 Fast Lane: visible 200 rows + scroll-to-110k jumps (<1s SLA, short 1h retention since messages carry expires_at)
create_topic "zi.enrich.p0.viewport" 4 3600000

# P1 Interactive Lane: single-row edits / re-enrich triggers from depends_on (24h retention)
create_topic "zi.enrich.p1.interactive" 4 86400000

# P2 Bulk Lane: 200 buckets keyed by sheet_id:bucket_id (8 partitions for parallel workers, 7d retention)
create_topic "zi.enrich.p2.bulk" 8 604800000

# Transactional Outbox / CDC relay -> ES 5MB _bulk partial updates + 2-Tier Live Dashboard (24h retention)
create_topic "cdc.sheet_rows" 4 86400000

# Dead Letter Queue: failed buckets after Circuit Breaker / exponential backoff exhaustion (14d retention for replay)
create_topic "enrich.dlq" 2 1209600000

echo ""
echo "Current Redpanda topics:"
docker compose exec -T redpanda rpk topic list
