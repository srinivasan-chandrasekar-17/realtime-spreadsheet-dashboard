import type { Redis } from 'ioredis';
import type {
  DashboardChartsResponse,
  GroupMetricBucket,
  SheetKpiSummary,
} from '@rsd/shared';
import type { SheetReadRepo } from '../repositories/sheet-read.repo.js';
import { ES_INDEX_NAME, type EsHttpClient } from '../search/es-client.js';

interface EsAggResponse {
  took: number;
  aggregations: {
    by_industry: {
      buckets: Array<{
        key: string;
        doc_count: number;
        sum_rev: { value: number };
        avg_rev: { value: number | null };
      }>;
    };
    by_country: {
      buckets: Array<{
        key: string;
        doc_count: number;
        sum_rev: { value: number };
        avg_rev: { value: number | null };
      }>;
    };
  };
}

/**
 * 2-Tier Real-Time Analytics Dashboard Service:
 * - Tier-1 (O(1) <2ms from Redis): Live KPI cards (enriched cells, restricted count, total revenue, %)
 * - Tier-2 (~10-30ms from ES columnar doc_values): Grouped charts by Industry & Country for Apache ECharts
 */
export class DashboardService {
  constructor(
    private readonly redis: Redis,
    private readonly es: EsHttpClient,
    private readonly readRepo: SheetReadRepo
  ) {}

  /** Tier-1: O(1) live KPI counters from Redis hash `kpi:sheet:${sheetId}`. */
  async getTier1Kpis(sheetId: string): Promise<SheetKpiSummary> {
    const t0 = performance.now();
    const [sheet, kpiHash] = await Promise.all([
      this.readRepo.getSheet(sheetId),
      this.redis.hgetall(`kpi:sheet:${sheetId}`),
    ]);

    const totalRows = sheet?.rowCount ?? 0;
    const enrichedCells = Number(kpiHash.enriched_cells ?? 0);
    const restrictedCells = Number(kpiHash.restricted_cells ?? 0);
    const totalRevenue = Number(kpiHash.total_revenue ?? 0);
    const currentVersion = Number(kpiHash.current_version ?? sheet?.version ?? 1);
    const completionPct =
      totalRows === 0
        ? 0
        : Number(
            Math.min(100, ((enrichedCells + restrictedCells) / totalRows) * 100).toFixed(2)
          );

    return {
      sheetId,
      totalRows,
      enrichedCells,
      restrictedCells,
      totalRevenue,
      completionPct,
      currentVersion,
      latencyMs: Number((performance.now() - t0).toFixed(2)),
    };
  }

  /**
   * Tier-2: Grouped aggregations from Elasticsearch `doc_values` with `_routing=sheet_id`.
   * Computes contacts + revenue rollups by Industry (s_07) and Country (s_08) in a single query.
   */
  async getTier2Charts(sheetId: string): Promise<DashboardChartsResponse> {
    const t0 = performance.now();
    const columns = await this.readRepo.getColumns(sheetId);

    const industrySlot =
      columns.find((c) => c.columnId === 'c7')?.esSlot ?? 's_07';
    const countrySlot =
      columns.find((c) => c.columnId === 'c8')?.esSlot ?? 's_08';
    const revenueSlot =
      columns.find((c) => c.enricherType === 'annual_revenue')?.esSlot ?? 'n_01';

    const res = await this.es.request<EsAggResponse>(
      `/${ES_INDEX_NAME}/_search?routing=${encodeURIComponent(sheetId)}`,
      {
        method: 'POST',
        body: {
          size: 0,
          query: {
            bool: {
              filter: [{ term: { sheet_id: sheetId } }],
            },
          },
          aggs: {
            by_industry: {
              terms: { field: industrySlot, size: 15 },
              aggs: {
                sum_rev: { sum: { field: revenueSlot } },
                avg_rev: { avg: { field: revenueSlot } },
              },
            },
            by_country: {
              terms: { field: countrySlot, size: 15 },
              aggs: {
                sum_rev: { sum: { field: revenueSlot } },
                avg_rev: { avg: { field: revenueSlot } },
              },
            },
          },
        },
      }
    );

    const mapBuckets = (
      raw: EsAggResponse['aggregations']['by_industry']['buckets']
    ): GroupMetricBucket[] =>
      raw.map((b) => ({
        key: b.key,
        docCount: b.doc_count,
        sumRevenue: Math.round(b.sum_rev.value ?? 0),
        avgRevenue: Math.round(b.avg_rev.value ?? 0),
      }));

    return {
      sheetId,
      byIndustry: mapBuckets(res.aggregations.by_industry.buckets),
      byCountry: mapBuckets(res.aggregations.by_country.buckets),
      esTookMs: res.took,
      latencyMs: Number((performance.now() - t0).toFixed(2)),
    };
  }
}
