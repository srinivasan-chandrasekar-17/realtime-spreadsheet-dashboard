export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export class CircuitBreakerOpenError extends Error {
  constructor(
    public readonly breakerName: string,
    public readonly retryAfterMs: number
  ) {
    super(
      `CircuitBreaker[${breakerName}] is OPEN — fast-failing (retry in ${retryAfterMs}ms)`
    );
    this.name = 'CircuitBreakerOpenError';
  }
}

export interface CircuitBreakerOptions {
  name: string;
  failureThreshold: number; // Consecutive failures before tripping OPEN
  resetTimeoutMs: number; // Cooldown before allowing a HALF_OPEN probe
  successThreshold?: number; // Consecutive HALF_OPEN successes to close (default 1)
}

/**
 * Production Circuit Breaker (CLOSED -> OPEN -> HALF_OPEN -> CLOSED).
 *
 * WHY?
 * During a downstream B2B API 503 outage or 429 storm (Edge Case #2), continuing to fire
 * thousands of worker requests wastes thread/socket pools and extends the outage.
 * Tripping OPEN fast-fails immediately so workers can back off or route buckets to `enrich.dlq`,
 * then safely probes recovery in HALF_OPEN after `resetTimeoutMs`.
 */
export class CircuitBreaker {
  private state: CircuitState = 'CLOSED';
  private consecutiveFailures = 0;
  private consecutiveSuccesses = 0;
  private openedAt = 0;
  private halfOpenProbeInFlight = false;
  private readonly successThreshold: number;

  constructor(private readonly opts: CircuitBreakerOptions) {
    this.successThreshold = opts.successThreshold ?? 1;
  }

  getState(): CircuitState {
    if (this.state === 'OPEN') {
      const elapsed = Date.now() - this.openedAt;
      if (elapsed >= this.opts.resetTimeoutMs) {
        this.state = 'HALF_OPEN';
        this.consecutiveSuccesses = 0;
        this.halfOpenProbeInFlight = false;
      }
    }
    return this.state;
  }

  getStats() {
    return {
      name: this.opts.name,
      state: this.getState(),
      consecutiveFailures: this.consecutiveFailures,
      consecutiveSuccesses: this.consecutiveSuccesses,
    };
  }

  async execute<T>(fn: () => Promise<T>): Promise<T> {
    const current = this.getState();

    if (current === 'OPEN') {
      const retryAfterMs = Math.max(
        0,
        this.opts.resetTimeoutMs - (Date.now() - this.openedAt)
      );
      throw new CircuitBreakerOpenError(this.opts.name, retryAfterMs);
    }

    if (current === 'HALF_OPEN') {
      if (this.halfOpenProbeInFlight) {
        // Only let ONE probe through at a time so we don't stampede a recovering provider
        throw new CircuitBreakerOpenError(this.opts.name, 250);
      }
      this.halfOpenProbeInFlight = true;
    }

    try {
      const result = await fn();
      this.onSuccess();
      return result;
    } catch (err) {
      this.onFailure();
      throw err;
    } finally {
      if (this.halfOpenProbeInFlight) {
        this.halfOpenProbeInFlight = false;
      }
    }
  }

  private onSuccess(): void {
    this.consecutiveFailures = 0;
    if (this.state === 'HALF_OPEN') {
      this.consecutiveSuccesses++;
      if (this.consecutiveSuccesses >= this.successThreshold) {
        this.state = 'CLOSED';
        this.consecutiveSuccesses = 0;
      }
    }
  }

  private onFailure(): void {
    this.consecutiveSuccesses = 0;
    this.consecutiveFailures++;

    if (
      this.state === 'HALF_OPEN' ||
      this.consecutiveFailures >= this.opts.failureThreshold
    ) {
      this.state = 'OPEN';
      this.openedAt = Date.now();
    }
  }
}
