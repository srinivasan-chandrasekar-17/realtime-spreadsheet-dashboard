import type { Redis } from 'ioredis';

/**
 * Cache-Aside + In-Flight Request Deduplication (Singleflight) backed by Redis 7.
 *
 * WHY BOTH Redis Cache-Aside AND In-Flight Singleflight?
 * 1. Across 200,000 B2B contacts there are only ~25,000 unique companies (~8 contacts/company).
 *    Caching company attributes by `zi_company_id` in Redis cuts upstream B2B API calls 5-8x (Edge Case #4).
 * 2. When 8 contacts of `ZI-100001` arrive in the same millisecond before Redis is populated,
 *    the in-memory `inFlight` map coalesces them into ONE upstream API call instead of 8!
 * 3. Every key is written with `SETEX` (TTL), so Redis `--maxmemory-policy volatile-lru`
 *    can safely evict cold companies without ever touching persistent job-control keys.
 */
export class B2bDedupCache {
  private readonly inFlight = new Map<string, Promise<unknown>>();
  public hits = 0;
  public misses = 0;
  public coalesced = 0;

  constructor(
    private readonly redis: Redis,
    private readonly ttlSeconds = 3600
  ) {}

  async getOrFetch<T>(
    cacheKey: string,
    fetcher: () => Promise<T>
  ): Promise<{ value: T; cacheHit: boolean }> {
    // 1. Check Redis Cache-Aside first
    const cached = await this.redis.get(cacheKey);
    if (cached !== null) {
      this.hits++;
      return { value: JSON.parse(cached) as T, cacheHit: true };
    }

    // 2. Check in-flight Singleflight map (coalesce concurrent misses in this process)
    const pending = this.inFlight.get(cacheKey) as Promise<T> | undefined;
    if (pending) {
      this.coalesced++;
      const value = await pending;
      return { value, cacheHit: true };
    }

    // 3. Cache miss: fetch upstream once, populate Redis with TTL, release in-flight lock
    this.misses++;
    const promise = (async () => {
      const fresh = await fetcher();
      await this.redis.setex(cacheKey, this.ttlSeconds, JSON.stringify(fresh));
      return fresh;
    })();

    this.inFlight.set(cacheKey, promise);
    try {
      const value = await promise;
      return { value, cacheHit: false };
    } finally {
      this.inFlight.delete(cacheKey);
    }
  }

  getStats() {
    const total = this.hits + this.misses + this.coalesced;
    const saved = this.hits + this.coalesced;
    return {
      totalLookups: total,
      redisHits: this.hits,
      inFlightCoalesced: this.coalesced,
      upstreamFetches: this.misses,
      hitRatePct: total === 0 ? 0 : Number(((saved / total) * 100).toFixed(1)),
      reductionFactor:
        this.misses === 0 ? 0 : Number((total / this.misses).toFixed(2)),
    };
  }
}
