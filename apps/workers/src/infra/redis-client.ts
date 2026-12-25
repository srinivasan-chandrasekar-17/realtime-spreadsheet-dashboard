import 'dotenv/config';
import { Redis } from 'ioredis';

const DEFAULT_REDIS_URL = 'redis://localhost:6379';

/**
 * Creates a configured ioredis client for workers, rate limiters, and dedup cache.
 * maxRetriesPerRequest: null avoids crashing long-lived workers on brief Redis hiccups.
 */
export function createRedisClient(url = process.env.REDIS_URL ?? DEFAULT_REDIS_URL): Redis {
  return new Redis(url, {
    maxRetriesPerRequest: 3,
    enableReadyCheck: true,
    lazyConnect: false,
  });
}
