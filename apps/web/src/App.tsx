import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type {
  DashboardChartsResponse,
  EnricherType,
  JobControlState,
  Sheet,
  SheetColumn,
  SheetKpiSummary,
  SheetSearchResponse,
} from '@rsd/shared';
import { AnalyticsPanel } from './components/AnalyticsPanel.js';
import {
  SpreadsheetGrid,
  type SpreadsheetGridHandle,
} from './components/SpreadsheetGrid.js';
import { RowLruCache } from './store/row-lru-cache.js';
import { SheetWsClient, type WsStatus } from './store/ws-client.js';

const ENRICHER_OPTIONS: Array<{
  type: EnricherType;
  label: string;
  dataType: 'number' | 'string';
  dependsOn: string[];
}> = [
  {
    type: 'annual_revenue',
    label: 'Annual Revenue (USD)',
    dataType: 'number',
    dependsOn: ['c1'],
  },
  {
    type: 'employee_count',
    label: 'Employee Count',
    dataType: 'number',
    dependsOn: ['c1'],
  },
  {
    type: 'tech_stack',
    label: 'Tech Stack',
    dataType: 'string',
    dependsOn: ['c1'],
  },
  {
    type: 'direct_phone',
    label: 'Direct Phone (DNC-aware)',
    dataType: 'string',
    dependsOn: ['c6'],
  },
];

export function App() {
  const [sheet, setSheet] = useState<Sheet | null>(null);
  const [columns, setColumns] = useState<SheetColumn[]>([]);
  const [wsStatus, setWsStatus] = useState<WsStatus>('connecting');
  const [kpis, setKpis] = useState<SheetKpiSummary | null>(null);
  const [charts, setCharts] = useState<DashboardChartsResponse | null>(null);
  const [showAnalytics, setShowAnalytics] = useState(true);
  const [toast, setToast] = useState<string | null>(null);

  // Search & Filter state (Elasticsearch sub-100ms)
  const [searchQuery, setSearchQuery] = useState('');
  const [industryFilter, setIndustryFilter] = useState('');
  const [filteredRowIndices, setFilteredRowIndices] = useState<number[] | null>(
    null
  );
  const [searchStats, setSearchStats] = useState<string | null>(null);

  // Active Enrichment Job state (for P0 scroll jumps + Pause/Resume/Cancel)
  const [activeJob, setActiveJob] = useState<{
    jobId: string;
    columnId: string;
    enricherType: EnricherType;
    state: JobControlState;
  } | null>(null);
  const [selectedEnricher, setSelectedEnricher] =
    useState<EnricherType>('annual_revenue');

  const gridRef = useRef<SpreadsheetGridHandle | null>(null);
  const wsRef = useRef<SheetWsClient | null>(null);
  const activeJobRef = useRef(activeJob);
  activeJobRef.current = activeJob;

  const cache = useMemo(
    () => (sheet ? new RowLruCache(sheet.sheetId) : null),
    [sheet?.sheetId]
  );

  const showToast = useCallback((msg: string) => {
    setToast(msg);
    setTimeout(() => setToast((prev) => (prev === msg ? null : prev)), 3500);
  }, []);

  const fetchDashboard = useCallback(async (sheetId: string) => {
    const [kpiRes, chartRes] = await Promise.all([
      fetch(`/api/sheets/${sheetId}/dashboard/kpis`),
      fetch(`/api/sheets/${sheetId}/dashboard/charts`),
    ]);
    if (kpiRes.ok) setKpis((await kpiRes.json()) as SheetKpiSummary);
    if (chartRes.ok) setCharts((await chartRes.json()) as DashboardChartsResponse);
  }, []);

  // Load first seeded 200k-row sheet on startup
  useEffect(() => {
    (async () => {
      const listRes = await fetch('/api/sheets');
      const { sheets } = (await listRes.json()) as { sheets: Sheet[] };
      if (sheets.length === 0) return;
      const first = sheets[0];
      const detailRes = await fetch(`/api/sheets/${first.sheetId}`);
      const detail = (await detailRes.json()) as {
        sheet: Sheet;
        columns: SheetColumn[];
      };
      setSheet(detail.sheet);
      setColumns(detail.columns);
      void fetchDashboard(detail.sheet.sheetId);
    })();
  }, [fetchDashboard]);

  // Connect WebSocket Observer Store + 150ms ENRICH_PATCH handler
  useEffect(() => {
    if (!sheet || !cache) return;

    const client = new SheetWsClient(sheet.sheetId, sheet.version, {
      onStatusChange: setWsStatus,
      onPatches: (patches) => {
        const repainted: number[] = [];
        for (const p of patches) {
          const idx = cache.applyPatch(p.rowId, p.cells, p.cellStates, p.version);
          if (idx !== null) repainted.push(idx);
        }
        if (repainted.length > 0) {
          gridRef.current?.repaintRows(repainted);
        }
        // Refresh O(1) Tier-1 Redis KPIs on live patches
        void fetch(`/api/sheets/${sheet.sheetId}/dashboard/kpis`)
          .then((r) => (r.ok ? r.json() : null))
          .then((data) => {
            if (data) setKpis(data as SheetKpiSummary);
          });
      },
      onFullCacheInvalidate: () => {
        cache.clear();
        gridRef.current?.scrollToRow(0);
        showToast('Reconnected after large update — refreshed visible viewport');
      },
    });

    client.connect();
    wsRef.current = client;
    return () => {
      client.disconnect();
      wsRef.current = null;
    };
  }, [sheet?.sheetId, cache, showToast]);

  // Sub-100ms Elasticsearch Search & Multi-Column Filter
  const runSearch = async () => {
    if (!sheet) return;
    if (!searchQuery.trim() && !industryFilter) {
      setFilteredRowIndices(null);
      setSearchStats(null);
      return;
    }

    const filters = industryFilter
      ? [{ columnId: 'c7', op: 'eq', value: industryFilter }]
      : [];

    const t0 = performance.now();
    const res = await fetch(`/api/sheets/${sheet.sheetId}/search`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        q: searchQuery.trim() || undefined,
        filters,
        size: 1000,
      }),
    });
    const data = (await res.json()) as SheetSearchResponse;
    const ms = Math.round(performance.now() - t0);
    setFilteredRowIndices(data.hits.map((h) => h.rowIndex));
    setSearchStats(
      `${data.total.toLocaleString()} matches in ${data.tookMs}ms (ES) / ${ms}ms total`
    );
  };

  // Add Dynamic Column (Zero ALTER TABLE) + Start P0/P2 Live Enrichment!
  const handleAddAndEnrich = async () => {
    if (!sheet) return;
    const preset = ENRICHER_OPTIONS.find((e) => e.type === selectedEnricher)!;

    const colRes = await fetch(`/api/sheets/${sheet.sheetId}/columns`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        displayName: preset.label,
        dataType: preset.dataType,
        enricherType: preset.type,
        dependsOn: preset.dependsOn,
      }),
    });
    const { column } = (await colRes.json()) as { column: SheetColumn };
    setColumns((prev) => [...prev, column]);

    const enrichRes = await fetch(`/api/sheets/${sheet.sheetId}/enrich`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        columnId: column.columnId,
        enricherType: preset.type,
        viewportStart: 0,
        viewportEnd: 199,
      }),
    });
    const job = (await enrichRes.json()) as {
      jobId: string;
      enqueuedBuckets: number;
    };

    setActiveJob({
      jobId: job.jobId,
      columnId: column.columnId,
      enricherType: preset.type,
      state: 'RUNNING',
    });
    showToast(
      `Added ${column.columnId} (${preset.label}) & started P0 + ${job.enqueuedBuckets} P2 buckets!`
    );
  };

  // Edge Case #5: Pause / Resume / Cancel active 200k job via Redis
  const handleJobControl = async (nextState: JobControlState) => {
    if (!activeJob) return;
    await fetch(`/api/jobs/${activeJob.jobId}/control`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ state: nextState }),
    });
    setActiveJob((prev) => (prev ? { ...prev, state: nextState } : null));
    showToast(`Job ${activeJob.jobId} -> ${nextState}`);
  };

  // Edge Case #1: Scroll jump to row 110,000 mid-backfill -> triggers P0 Fast Lane (<1s SLA)
  const handleJump110k = () => {
    gridRef.current?.scrollToRow(110_000);
    if (activeJob) {
      wsRef.current?.sendViewportJump({
        startIndex: 110_000,
        endIndex: 110_199,
        jobId: activeJob.jobId,
        columnId: activeJob.columnId,
        enricherType: activeJob.enricherType,
      });
      showToast('Jumped to Row 110,000 -> fired P0 Fast-Lane enrichment (<1s SLA)');
    } else {
      showToast('Jumped to Row 110,000 (200-row LRU block fetched on demand)');
    }
  };

  const handleViewportChange = useCallback(
    (startIndex: number, endIndex: number) => {
      const job = activeJobRef.current;
      if (job && job.state === 'RUNNING') {
        wsRef.current?.sendViewportJump({
          startIndex,
          endIndex,
          jobId: job.jobId,
          columnId: job.columnId,
          enricherType: job.enricherType,
        });
      }
    },
    []
  );

  // O(1) LexoRank column reorder
  const handleColumnReorder = useCallback(
    async (fromIdx: number, toIdx: number) => {
      if (!sheet || fromIdx === toIdx) return;
      const next = [...columns];
      const [moved] = next.splice(fromIdx, 1);
      next.splice(toIdx, 0, moved);
      setColumns(next);

      const prevPos = toIdx > 0 ? next[toIdx - 1].position : null;
      const nextPos = toIdx < next.length - 1 ? next[toIdx + 1].position : null;

      const res = await fetch(
        `/api/sheets/${sheet.sheetId}/columns/${moved.columnId}`,
        {
          method: 'PATCH',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ prevPosition: prevPos, nextPosition: nextPos }),
        }
      );
      if (res.ok) {
        const { position } = (await res.json()) as { position?: string };
        if (position) {
          setColumns((cols) =>
            cols.map((c) =>
              c.columnId === moved.columnId ? { ...c, position } : c
            )
          );
        }
      }
    },
    [columns, sheet]
  );

  if (!sheet || !cache) {
    return (
      <div className="loading-screen">
        <h2>Loading 200k-Row B2B Spreadsheet...</h2>
        <p>Make sure API (`npm run api:dev`) and Postgres (`npm run db:seed`) are running.</p>
      </div>
    );
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <span className="logo-dot" />
          <div>
            <h1>{sheet.name}</h1>
            <span className="subtitle">
              {sheet.rowCount.toLocaleString()} live rows • Glide Canvas + LRU Cache
            </span>
          </div>
        </div>

        <div className="toolbar-controls">
          <input
            className="search-input"
            placeholder="ES full-text search (e.g. VP of Engineering Cloud)..."
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
            onKeyDown={(e) => e.key === 'Enter' && void runSearch()}
          />
          <select
            className="select-input"
            value={industryFilter}
            onChange={(e) => setIndustryFilter(e.target.value)}
          >
            <option value="">All Industries</option>
            <option value="Cloud Software">Cloud Software</option>
            <option value="FinTech">FinTech</option>
            <option value="Cybersecurity">Cybersecurity</option>
            <option value="Data Infrastructure">Data Infrastructure</option>
            <option value="Healthcare Tech">Healthcare Tech</option>
          </select>
          <button className="btn-secondary" onClick={() => void runSearch()}>
            Search
          </button>
          {filteredRowIndices && (
            <button
              className="btn-ghost"
              onClick={() => {
                setSearchQuery('');
                setIndustryFilter('');
                setFilteredRowIndices(null);
                setSearchStats(null);
              }}
            >
              Clear
            </button>
          )}
        </div>

        <div className="status-group">
          <span className={`ws-pill ws-${wsStatus}`}>WS: {wsStatus}</span>
          <button
            className="btn-ghost"
            onClick={() => setShowAnalytics((v) => !v)}
          >
            {showAnalytics ? 'Hide Charts' : 'Show Charts'}
          </button>
        </div>
      </header>

      <div className="actionbar">
        <div className="enrich-controls">
          <select
            className="select-input"
            value={selectedEnricher}
            onChange={(e) => setSelectedEnricher(e.target.value as EnricherType)}
          >
            {ENRICHER_OPTIONS.map((opt) => (
              <option key={opt.type} value={opt.type}>
                ⚡ {opt.label}
              </option>
            ))}
          </select>
          <button className="btn-primary" onClick={() => void handleAddAndEnrich()}>
            + Add &amp; Enrich Column (200k)
          </button>
          <button className="btn-secondary" onClick={handleJump110k}>
            Jump to Row 110,000 (P0)
          </button>
        </div>

        {activeJob && (
          <div className="job-controls">
            <span className="job-badge">
              Job {activeJob.jobId} ({activeJob.state})
            </span>
            {activeJob.state === 'RUNNING' ? (
              <button
                className="btn-warn"
                onClick={() => void handleJobControl('PAUSED')}
              >
                Pause
              </button>
            ) : activeJob.state === 'PAUSED' ? (
              <button
                className="btn-primary"
                onClick={() => void handleJobControl('RUNNING')}
              >
                Resume
              </button>
            ) : null}
            {activeJob.state !== 'CANCELLED' && (
              <button
                className="btn-danger"
                onClick={() => void handleJobControl('CANCELLED')}
              >
                Cancel
              </button>
            )}
          </div>
        )}

        {searchStats && <span className="search-stats">{searchStats}</span>}
      </div>

      <main className="workspace">
        <SpreadsheetGrid
          ref={gridRef}
          sheetId={sheet.sheetId}
          rowCount={sheet.rowCount}
          columns={columns}
          cache={cache}
          filteredRowIndices={filteredRowIndices}
          onViewportChange={handleViewportChange}
          onColumnReorder={handleColumnReorder}
          onCellCommitted={(v) => wsRef.current?.updateVersion(v)}
          onToast={showToast}
        />

        {showAnalytics && (
          <AnalyticsPanel
            kpis={kpis}
            charts={charts}
            onRefreshCharts={() => void fetchDashboard(sheet.sheetId)}
          />
        )}
      </main>

      {toast && <div className="toast">{toast}</div>}
    </div>
  );
}
