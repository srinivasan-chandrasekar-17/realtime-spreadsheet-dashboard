import type { Redis } from 'ioredis';

/**
 * Atomic Redis Lua Token Bucket script.
 *
 * WHY Lua inside Redis instead of GET -> compute -> SET in Node.js?
 * Multiple P0/P1/P2 workers run concurrently. Non-atomic read-modify-write lets parallel
 * workers read the same token count and blow past the tenant's downstream RPS quota.
 * Redis executes Lua atomically on its single event loop thread with zero race conditions.
 *
 * KEYS[1] = bucket hash key (e.g. "ratelimit:tb:tenant-acme")
 * ARGV[1] = capacity (max burst tokens)
 * ARGV[2] = refillRatePerSec
 * ARGV[3] = nowMs
 * ARGV[4] = requestedTokens
 * ARGV[5] = ttlMs (auto-expire idle tenant buckets)
 *
 * Returns: { allowed (0|1), remainingTokens (int), retryAfterMs (int) }
 */
const TOKEN_BUCKET_LUA = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

local data = redis.call('HMGET', key, 'tokens', 'last_refill_ms')
local tokens = tonumber(data[1])
local last_refill_ms = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  last_refill_ms = now_ms
else
  local elapsed_ms = math.max(0, now_ms - last_refill_ms)
  local refilled = (elapsed_ms / 1000.0) * refill_rate
  tokens = math.min(capacity, tokens + refilled)
  last_refill_ms = now_ms
end

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  local deficit = requested - tokens
  retry_after_ms = math.ceil((deficit / refill_rate) * 1000.0)
end

redis.call('HSET', key, 'tokens', tokens, 'last_refill_ms', last_refill_ms)
redis.call('PEXPIRE', key, ttl_ms)

return { allowed, math.floor(tokens), retry_after_ms }
`;

export interface TokenBucketResult {
  allowed: boolean;
  remainingTokens: number;
  retryAfterMs: number;
}

export interface TokenBucketConfig {
  capacity: number; // Max burst size
  refillRatePerSec: number; // Sustained RPS per tenant
  ttlMs?: number;
}

export class RedisTokenBucket {
  private readonly ttlMs: number;

  constructor(
    private readonly redis: Redis,
    private readonly config: TokenBucketConfig
  ) {
    this.ttlMs = config.ttlMs ?? 60_000;
  }

  async tryConsume(tenantId: string, tokens = 1): Promise<TokenBucketResult> {
    const key = `ratelimit:tb:${tenantId}`;
    const res = (await this.redis.eval(
      TOKEN_BUCKET_LUA,
      1,
      key,
      String(this.config.capacity),
      String(this.config.refillRatePerSec),
      String(Date.now()),
      String(tokens),
      String(this.ttlMs)
    )) as [number, number, number];

    return {
      allowed: res[0] === 1,
      remainingTokens: Number(res[1]),
      retryAfterMs: Number(res[2]),
    };
  }

  /**
   * Waits up to `maxWaitMs` for a token to become available, returning true if acquired.
   * Useful for P2 bulk workers to pace cleanly without dropping work.
   */
  async acquire(
    tenantId: string,
    tokens = 1,
    maxWaitMs = 2_000
  ): Promise<boolean> {
    const deadline = Date.now() + maxWaitMs;
    while (true) {
      const res = await this.tryConsume(tenantId, tokens);
      if (res.allowed) return true;

      const remainingWait = deadline - Date.now();
      if (remainingWait <= 0) return false;

      const sleepMs = Math.min(res.retryAfterMs, remainingWait, 250);
      await new Promise((r) => setTimeout(r, Math.max(10, sleepMs)));
    }
  }
}
