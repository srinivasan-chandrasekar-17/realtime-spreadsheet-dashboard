import 'dotenv/config';
import { createRedisClient } from '../apps/workers/src/infra/redis-client.js';
import { B2bDedupCache } from '../apps/workers/src/cache/b2b-dedup-cache.js';
import {
  CircuitBreaker,
  CircuitBreakerOpenError,
} from '../apps/workers/src/resilience/circuit-breaker.js';
import { RedisTokenBucket } from '../apps/workers/src/resilience/redis-token-bucket.js';
import { MockB2bGraphClient } from '../apps/workers/src/providers/mock-b2b-graph.client.js';
import { ColumnEnricherFactory } from '../apps/workers/src/enrichers/column-enricher.js';

async function main() {
  const redis = createRedisClient();

  // Clear only our test keys so the benchmark starts from a cold cache
  const oldKeys = await redis.keys('zi:*');
  if (oldKeys.length > 0) await redis.del(...oldKeys);
  await redis.del('ratelimit:tb:tenant-step4-test', 'ratelimit:tb:tenant-burst-test');

  const client = new MockB2bGraphClient(5); // 5ms simulated API latency
  const cache = new B2bDedupCache(redis, 3600);
  const tokenBucket = new RedisTokenBucket(redis, {
    capacity: 200,
    refillRatePerSec: 200,
  });
  const circuitBreaker = new CircuitBreaker({
    name: 'mock-b2b-graph',
    failureThreshold: 3,
    resetTimeoutMs: 600,
  });

  const factory = new ColumnEnricherFactory({
    client,
    cache,
    tokenBucket,
    circuitBreaker,
  });

  console.log('=== Step 4 Verification & Benchmark ===\n');

  // -------------------------------------------------------------------------
  // Test 1 (Edge Case #4): 1,000 contacts across 125 unique companies (~8x dedup)
  // -------------------------------------------------------------------------
  const revenueEnricher = factory.get('annual_revenue');
  const t0 = performance.now();
  const CONCURRENCY = 20;
  const TOTAL_CONTACTS = 1_000;
  const UNIQUE_COMPANIES = 125;

  for (let start = 0; start < TOTAL_CONTACTS; start += CONCURRENCY) {
    const batch = [];
    for (let i = start; i < start + CONCURRENCY; i++) {
      const companyId = `ZI-${100001 + (i % UNIQUE_COMPANIES)}`;
      batch.push(
        revenueEnricher.enrich({
          tenantId: 'tenant-step4-test',
          sheetId: 'sheet-test',
          rowId: `row-${i}`,
          cells: { c1: companyId, c3: `company${i % UNIQUE_COMPANIES}.io` },
          dncFlag: false,
        })
      );
    }
    await Promise.all(batch);
  }
  const dedupMs = (performance.now() - t0).toFixed(1);
  const cacheStats = cache.getStats();

  console.log('1. Redis B2B Dedup Cache + Singleflight (Edge Case #4):');
  console.log(
    `   1,000 contacts / 125 unique companies completed in ${dedupMs} ms`
  );
  console.log(
    `   MockB2bGraph API calls: ${client.apiCallCount} (instead of 1,000 -> ${cacheStats.reductionFactor}x reduction, ${cacheStats.hitRatePct}% saved)`
  );
  console.log(
    `   Redis hits: ${cacheStats.redisHits} | In-flight coalesced: ${cacheStats.inFlightCoalesced}\n`
  );

  // -------------------------------------------------------------------------
  // Test 2: Atomic Redis Lua Token Bucket Rate Limiter
  // -------------------------------------------------------------------------
  const strictBucket = new RedisTokenBucket(redis, {
    capacity: 5,
    refillRatePerSec: 10,
  });
  let allowedCount = 0;
  let throttledCount = 0;
  for (let i = 0; i < 8; i++) {
    const r = await strictBucket.tryConsume('tenant-burst-test', 1);
    if (r.allowed) allowedCount++;
    else throttledCount++;
  }
  console.log('2. Redis Lua Token Bucket (capacity=5, burst=8):');
  console.log(`   Allowed: ${allowedCount} | Throttled: ${throttledCount}\n`);

  // -------------------------------------------------------------------------
  // Test 3 (Edge Case #2): Circuit Breaker CLOSED -> OPEN -> HALF_OPEN -> CLOSED
  // -------------------------------------------------------------------------
  console.log('3. Circuit Breaker 503 Outage & Recovery (Edge Case #2):');
  client.setFaultMode('503');
  for (let attempt = 1; attempt <= 4; attempt++) {
    try {
      await circuitBreaker.execute(() => client.fetchCompanyProfile('ZI-999999'));
    } catch (err) {
      const label =
        err instanceof CircuitBreakerOpenError
          ? 'FAST-FAILED (Circuit OPEN)'
          : `Provider 503 (state=${circuitBreaker.getState()})`;
      console.log(`   Attempt ${attempt}: ${label}`);
    }
  }

  // Wait for cooldown (600ms) -> state transitions to HALF_OPEN, heal provider -> closes!
  await new Promise((r) => setTimeout(r, 650));
  console.log(`   After cooldown -> state=${circuitBreaker.getState()}`);
  client.setFaultMode('none');
  const recovered = await circuitBreaker.execute(() =>
    client.fetchCompanyProfile('ZI-999999')
  );
  console.log(
    `   HALF_OPEN probe succeeded (revenue=$${(recovered.annualRevenue / 1e6).toFixed(0)}M) -> state=${circuitBreaker.getState()}\n`
  );

  // -------------------------------------------------------------------------
  // Test 4 (Edge Case #9): DNC / GDPR Opt-Out -> RESTRICTED, 0 credits, 0 API calls
  // -------------------------------------------------------------------------
  const phoneEnricher = factory.get('direct_phone');
  const callsBefore = client.apiCallCount;
  const dncResult = await phoneEnricher.enrich({
    tenantId: 'tenant-step4-test',
    sheetId: 'sheet-test',
    rowId: 'row-dnc',
    cells: { c1: 'ZI-100003', c6: 'lukas.lindqvist@nordicbiolabs.se' },
    dncFlag: true,
  });
  console.log('4. DNC / GDPR Opt-Out Direct Phone Check (Edge Case #9):');
  console.log(
    `   state=${dncResult.state} | creditsToCharge=${dncResult.creditsToCharge} | API calls made=${client.apiCallCount - callsBefore}`
  );

  await redis.quit();
}

main().catch((err) => {
  console.error('Step 4 verification failed:', err);
  process.exit(1);
});
