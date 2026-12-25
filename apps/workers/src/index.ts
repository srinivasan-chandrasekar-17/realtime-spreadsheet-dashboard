import 'dotenv/config';
import { B2bDedupCache } from './cache/b2b-dedup-cache.js';
import { ColumnEnricherFactory } from './enrichers/column-enricher.js';
import { createWorkerPgPool, WorkerRowStore } from './infra/pg-pool.js';
import { createRedisClient } from './infra/redis-client.js';
import { EnrichProducer } from './kafka/enrich-producer.js';
import { EnrichWorkerRunner } from './kafka/enrich-workers.js';
import { JobControlService } from './kafka/job-control.js';
import { createKafkaClient } from './kafka/kafka-client.js';
import { MockB2bGraphClient } from './providers/mock-b2b-graph.client.js';
import { CircuitBreaker } from './resilience/circuit-breaker.js';
import { RedisTokenBucket } from './resilience/redis-token-bucket.js';

async function main() {
  const pool = createWorkerPgPool();
  const redis = createRedisClient();
  const kafka = createKafkaClient('rsd-workers');

  const rowStore = new WorkerRowStore(pool);
  const jobControl = new JobControlService(redis);
  const producer = new EnrichProducer(kafka);

  const client = new MockB2bGraphClient(5);
  const cache = new B2bDedupCache(redis, 3600);
  const tokenBucket = new RedisTokenBucket(redis, {
    capacity: 500,
    refillRatePerSec: 300,
  });
  const circuitBreaker = new CircuitBreaker({
    name: 'mock-b2b-graph',
    failureThreshold: 5,
    resetTimeoutMs: 5_000,
  });

  const enricherFactory = new ColumnEnricherFactory({
    client,
    cache,
    tokenBucket,
    circuitBreaker,
  });

  const runner = new EnrichWorkerRunner({
    kafka,
    rowStore,
    enricherFactory,
    jobControl,
    producer,
  });

  await runner.start();
  console.log('Enrichment workers started (P0 viewport, P1 interactive, P2 bulk).');

  const shutdown = async () => {
    console.log('\nShutting down workers cleanly...');
    await runner.stop();
    await producer.disconnect();
    await redis.quit();
    await pool.end();
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('Worker startup failed:', err);
  process.exit(1);
});
