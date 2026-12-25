import * as echarts from 'echarts';
import { useEffect, useRef } from 'react';
import type { DashboardChartsResponse, SheetKpiSummary } from '@rsd/shared';

export interface AnalyticsPanelProps {
  kpis: SheetKpiSummary | null;
  charts: DashboardChartsResponse | null;
  onRefreshCharts: () => void;
}

/**
 * 2-Tier Live Analytics Dashboard:
 * - Tier-1 (O(1) Redis): Live KPI cards updated as rows enrich or edit
 * - Tier-2 (ES doc_values): Apache ECharts bar + donut charts
 */
export function AnalyticsPanel({
  kpis,
  charts,
  onRefreshCharts,
}: AnalyticsPanelProps) {
  const industryRef = useRef<HTMLDivElement | null>(null);
  const countryRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!industryRef.current || !charts) return;
    const chart = echarts.init(industryRef.current);
    const top = charts.byIndustry.slice(0, 8);

    chart.setOption({
      backgroundColor: 'transparent',
      tooltip: { trigger: 'axis' },
      grid: { left: 105, right: 16, top: 16, bottom: 24 },
      xAxis: {
        type: 'value',
        axisLabel: { color: '#94a3b8', fontSize: 10 },
        splitLine: { lineStyle: { color: '#1e293b' } },
      },
      yAxis: {
        type: 'category',
        data: top.map((b) => b.key),
        axisLabel: { color: '#cbd5e1', fontSize: 11 },
      },
      series: [
        {
          name: 'Contacts',
          type: 'bar',
          data: top.map((b) => b.docCount),
          itemStyle: { color: '#6366f1', borderRadius: [0, 4, 4, 0] },
        },
      ],
    });

    const onResize = () => chart.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      chart.dispose();
    };
  }, [charts]);

  useEffect(() => {
    if (!countryRef.current || !charts) return;
    const chart = echarts.init(countryRef.current);
    const top = charts.byCountry.slice(0, 8);

    chart.setOption({
      backgroundColor: 'transparent',
      tooltip: { trigger: 'item' },
      series: [
        {
          name: 'Country',
          type: 'pie',
          radius: ['42%', '72%'],
          label: { color: '#cbd5e1', fontSize: 11 },
          data: top.map((b) => ({ name: b.key, value: b.docCount })),
        },
      ],
    });

    const onResize = () => chart.resize();
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('resize', onResize);
      chart.dispose();
    };
  }, [charts]);

  return (
    <aside className="analytics-panel">
      <div className="panel-header">
        <h3>Live Analytics</h3>
        <button className="btn-ghost" onClick={onRefreshCharts}>
          Refresh ES
        </button>
      </div>

      {/* Tier-1 KPI Cards (O(1) Redis) */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <span className="kpi-label">Total Rows</span>
          <strong className="kpi-value">
            {(kpis?.totalRows ?? 0).toLocaleString()}
          </strong>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Enriched Cells</span>
          <strong className="kpi-value accent-green">
            {(kpis?.enrichedCells ?? 0).toLocaleString()}
          </strong>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">Pipeline Revenue</span>
          <strong className="kpi-value accent-indigo">
            ${((kpis?.totalRevenue ?? 0) / 1e9).toFixed(2)}B
          </strong>
        </div>
        <div className="kpi-card">
          <span className="kpi-label">DNC Restricted</span>
          <strong className="kpi-value accent-rose">
            {(kpis?.restrictedCells ?? 0).toLocaleString()}
          </strong>
        </div>
      </div>

      <div className="kpi-meta">
        <span>Tier-1 Redis: {kpis ? `${kpis.latencyMs} ms` : '—'}</span>
        <span>Tier-2 ES: {charts ? `${charts.esTookMs} ms` : '—'}</span>
        <span>v{kpis?.currentVersion ?? 1}</span>
      </div>

      {/* Tier-2 Apache ECharts */}
      <div className="chart-box">
        <h4>Contacts by Industry (ES Agg)</h4>
        <div ref={industryRef} className="chart-canvas" />
      </div>

      <div className="chart-box">
        <h4>Prospects by Country (ES Agg)</h4>
        <div ref={countryRef} className="chart-canvas" />
      </div>
    </aside>
  );
}
