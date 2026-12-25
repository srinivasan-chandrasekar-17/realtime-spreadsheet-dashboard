export type ProviderFaultMode = 'none' | '503' | '429';

export class DownstreamProviderError extends Error {
  constructor(
    public readonly statusCode: 429 | 503,
    message: string
  ) {
    super(message);
    this.name = 'DownstreamProviderError';
  }
}

export interface B2bCompanyProfile {
  ziCompanyId: string;
  annualRevenue: number; // USD (e.g. 42_500_000)
  employeeCount: number; // Headcount (e.g. 640)
  techStack: string; // Comma-separated B2B stack
}

const TECH_STACKS = [
  'AWS, Snowflake, Kubernetes, Datadog, Salesforce',
  'GCP, BigQuery, Terraform, Stripe, HubSpot',
  'Azure, Databricks, Kafka, Okta, ServiceNow',
  'AWS, PostgreSQL, Redis, React, Segment',
  'AWS, Redpanda, Elasticsearch, Fastify, Grafana',
  'GCP, ClickHouse, Go, Envoy, Linear',
];

/**
 * Deterministic Mock B2B Data Graph Provider (NO LLM needed).
 * Generates realistic company & contact enrichment data deterministically from company_id/email,
 * with built-in fault injection (`503` outage / `429` burst) for resilience & chaos testing.
 */
export class MockB2bGraphClient {
  private faultMode: ProviderFaultMode = 'none';
  public apiCallCount = 0;

  constructor(private readonly latencyMs = 8) {}

  setFaultMode(mode: ProviderFaultMode): void {
    this.faultMode = mode;
  }

  getFaultMode(): ProviderFaultMode {
    return this.faultMode;
  }

  resetStats(): void {
    this.apiCallCount = 0;
  }

  async fetchCompanyProfile(
    ziCompanyId: string,
    _domain?: string
  ): Promise<B2bCompanyProfile> {
    this.apiCallCount++;
    await this.simulateNetworkAndFaults();

    const hash = stableHash(ziCompanyId);
    // Deterministic realistic B2B bands: $2M to $850M revenue, 25 to 12,000 employees
    const annualRevenue = ((hash % 848) + 2) * 1_000_000;
    const employeeCount = ((hash * 7) % 11_975) + 25;
    const techStack = TECH_STACKS[hash % TECH_STACKS.length];

    return {
      ziCompanyId,
      annualRevenue,
      employeeCount,
      techStack,
    };
  }

  async fetchDirectPhone(email: string): Promise<string> {
    this.apiCallCount++;
    await this.simulateNetworkAndFaults();

    const hash = stableHash(email);
    const area = 200 + (hash % 700);
    const prefix = 200 + ((hash >> 4) % 700);
    const line = 1000 + ((hash >> 8) % 9000);
    return `+1-${area}-${prefix}-${line}`;
  }

  private async simulateNetworkAndFaults(): Promise<void> {
    if (this.latencyMs > 0) {
      await new Promise((r) => setTimeout(r, this.latencyMs));
    }
    if (this.faultMode === '503') {
      throw new DownstreamProviderError(
        503,
        'MockB2bGraph 503 Service Unavailable (simulated downstream outage)'
      );
    }
    if (this.faultMode === '429') {
      throw new DownstreamProviderError(
        429,
        'MockB2bGraph 429 Too Many Requests (simulated burst throttle)'
      );
    }
  }
}

function stableHash(input: string): number {
  let h = 2166136261;
  for (let i = 0; i < input.length; i++) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return Math.abs(h);
}
