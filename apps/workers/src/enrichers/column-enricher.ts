import type { CellValue, EnricherType } from '@rsd/shared';
import type { B2bDedupCache } from '../cache/b2b-dedup-cache.js';
import type { MockB2bGraphClient } from '../providers/mock-b2b-graph.client.js';
import type { CircuitBreaker } from '../resilience/circuit-breaker.js';
import type { RedisTokenBucket } from '../resilience/redis-token-bucket.js';

export interface EnrichContext {
  tenantId: string;
  sheetId: string;
  rowId: string;
  cells: Record<string, CellValue>;
  dncFlag: boolean;
}

export interface EnrichResult {
  value: CellValue;
  state: 'DONE' | 'RESTRICTED';
  creditsToCharge: number;
  cacheHit: boolean;
}

/**
 * Strategy Pattern (SOLID - Open/Closed Principle):
 * Each B2B enrichment column implements `ColumnEnricher`.
 * Adding a new enricher (e.g. `funding_stage`) requires zero changes to Kafka workers.
 */
export interface ColumnEnricher {
  readonly type: EnricherType;
  enrich(ctx: EnrichContext): Promise<EnrichResult>;
}

export interface EnricherDeps {
  client: MockB2bGraphClient;
  cache: B2bDedupCache;
  tokenBucket: RedisTokenBucket;
  circuitBreaker: CircuitBreaker;
}

abstract class CompanyProfileEnricher implements ColumnEnricher {
  abstract readonly type: EnricherType;

  constructor(protected readonly deps: EnricherDeps) {}

  protected abstract extractField(profile: {
    annualRevenue: number;
    employeeCount: number;
    techStack: string;
  }): CellValue;

  async enrich(ctx: EnrichContext): Promise<EnrichResult> {
    const ziCompanyId = String(ctx.cells.c1 ?? '');
    const domain = String(ctx.cells.c3 ?? '');
    if (!ziCompanyId) {
      return { value: null, state: 'DONE', creditsToCharge: 0, cacheHit: false };
    }

    // Company-level dedup key: 8 contacts at the same company share 1 cached profile (5-8x API savings!)
    const cacheKey = `zi:company:profile:${ziCompanyId}`;
    const { value: profile, cacheHit } = await this.deps.cache.getOrFetch(
      cacheKey,
      async () => {
        // Only consume a rate-limit token & hit the Circuit Breaker on a real cache MISS
        const acquired = await this.deps.tokenBucket.acquire(ctx.tenantId, 1, 2_000);
        if (!acquired) {
          throw new Error(`Tenant ${ctx.tenantId} exceeded Token Bucket rate limit`);
        }
        return this.deps.circuitBreaker.execute(() =>
          this.deps.client.fetchCompanyProfile(ziCompanyId, domain)
        );
      }
    );

    return {
      value: this.extractField(profile),
      state: 'DONE',
      creditsToCharge: 1,
      cacheHit,
    };
  }
}

export class AnnualRevenueEnricher extends CompanyProfileEnricher {
  readonly type: EnricherType = 'annual_revenue';
  protected extractField(p: { annualRevenue: number }): CellValue {
    return p.annualRevenue;
  }
}

export class EmployeeCountEnricher extends CompanyProfileEnricher {
  readonly type: EnricherType = 'employee_count';
  protected extractField(p: { employeeCount: number }): CellValue {
    return p.employeeCount;
  }
}

export class TechStackEnricher extends CompanyProfileEnricher {
  readonly type: EnricherType = 'tech_stack';
  protected extractField(p: { techStack: string }): CellValue {
    return p.techStack;
  }
}

/**
 * Contact-level enricher that enforces Edge Case #9 (DNC / GDPR opt-out):
 * Immediately returns RESTRICTED with 0 credits charged and 0 upstream API calls!
 */
export class DirectPhoneEnricher implements ColumnEnricher {
  readonly type: EnricherType = 'direct_phone';

  constructor(private readonly deps: EnricherDeps) {}

  async enrich(ctx: EnrichContext): Promise<EnrichResult> {
    if (ctx.dncFlag) {
      return {
        value: null,
        state: 'RESTRICTED',
        creditsToCharge: 0,
        cacheHit: false,
      };
    }

    const email = String(ctx.cells.c6 ?? '');
    if (!email) {
      return { value: null, state: 'DONE', creditsToCharge: 0, cacheHit: false };
    }

    const cacheKey = `zi:contact:phone:${email}`;
    const { value: phone, cacheHit } = await this.deps.cache.getOrFetch(
      cacheKey,
      async () => {
        const acquired = await this.deps.tokenBucket.acquire(ctx.tenantId, 1, 2_000);
        if (!acquired) {
          throw new Error(`Tenant ${ctx.tenantId} exceeded Token Bucket rate limit`);
        }
        return this.deps.circuitBreaker.execute(() =>
          this.deps.client.fetchDirectPhone(email)
        );
      }
    );

    return {
      value: phone,
      state: 'DONE',
      creditsToCharge: 1,
      cacheHit,
    };
  }
}

/** Factory Pattern (SOLID) resolving `enricher_type` -> concrete `ColumnEnricher` strategy. */
export class ColumnEnricherFactory {
  private readonly strategies: Map<EnricherType, ColumnEnricher>;

  constructor(deps: EnricherDeps) {
    const list: ColumnEnricher[] = [
      new AnnualRevenueEnricher(deps),
      new EmployeeCountEnricher(deps),
      new TechStackEnricher(deps),
      new DirectPhoneEnricher(deps),
    ];
    this.strategies = new Map(list.map((e) => [e.type, e]));
  }

  get(type: EnricherType): ColumnEnricher {
    const enricher = this.strategies.get(type);
    if (!enricher) {
      throw new Error(`Unsupported enricher type: ${type}`);
    }
    return enricher;
  }
}
