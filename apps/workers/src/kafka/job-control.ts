import type { Redis } from 'ioredis';
import type { JobControlState } from '@rsd/shared';

/**
 * Edge Case #5: Mid-200k job Pause / Resume / Cancel control backed by Redis.
 *
 * WHY NO TTL on `job:state:${jobId}`?
 * Redis is configured with `--maxmemory-policy volatile-lru`, so persistent keys without a TTL
 * are NEVER silently evicted even when the B2B dedup cache fills memory.
 */
export class JobControlService {
  constructor(private readonly redis: Redis) {}

  private key(jobId: string): string {
    return `job:state:${jobId}`;
  }

  async setState(jobId: string, state: JobControlState): Promise<void> {
    await this.redis.set(this.key(jobId), state);
  }

  async getState(jobId: string): Promise<JobControlState> {
    const val = await this.redis.get(this.key(jobId));
    if (val === 'PAUSED' || val === 'CANCELLED') return val;
    return 'RUNNING';
  }

  /**
   * Called periodically inside P2 bucket loops:
   * - Returns 'RUNNING' immediately if active.
   * - Waits cleanly while 'PAUSED' until resumed or cancelled.
   * - Returns 'CANCELLED' so the worker aborts remaining rows immediately.
   */
  async waitIfPaused(
    jobId: string,
    pollIntervalMs = 200
  ): Promise<'RUNNING' | 'CANCELLED'> {
    while (true) {
      const state = await this.getState(jobId);
      if (state === 'RUNNING' || state === 'CANCELLED') {
        return state;
      }
      await new Promise((r) => setTimeout(r, pollIntervalMs));
    }
  }
}
