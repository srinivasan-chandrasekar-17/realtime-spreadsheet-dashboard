import {
  DataEditor,
  GridCellKind,
  type DataEditorRef,
  type EditableGridCell,
  type GridCell,
  type GridColumn,
  type Item,
  type Rectangle,
} from '@glideapps/glide-data-grid';
import '@glideapps/glide-data-grid/dist/index.css';
import {
  forwardRef,
  useCallback,
  useImperativeHandle,
  useMemo,
  useRef,
} from 'react';
import type { CellValue, SheetColumn } from '@rsd/shared';
import type { RowLruCache } from '../store/row-lru-cache.js';

export interface SpreadsheetGridHandle {
  scrollToRow: (rowIndex: number) => void;
  repaintRows: (rowIndices: number[]) => void;
}

export interface SpreadsheetGridProps {
  sheetId: string;
  rowCount: number;
  columns: SheetColumn[];
  cache: RowLruCache;
  /** Optional ES search result row indices; when set, grid renders only matching rows. */
  filteredRowIndices: number[] | null;
  onViewportChange: (startIndex: number, endIndex: number) => void;
  onColumnReorder: (fromIndex: number, toIndex: number) => Promise<void>;
  onCellCommitted: (newVersion: number) => void;
  onToast: (msg: string) => void;
}

export const SpreadsheetGrid = forwardRef<
  SpreadsheetGridHandle,
  SpreadsheetGridProps
>(function SpreadsheetGrid(props, ref) {
  const {
    sheetId,
    rowCount,
    columns,
    cache,
    filteredRowIndices,
    onViewportChange,
    onColumnReorder,
    onCellCommitted,
    onToast,
  } = props;

  const gridRef = useRef<DataEditorRef | null>(null);
  const lastRangeRef = useRef<{ start: number; end: number }>({
    start: 0,
    end: 50,
  });

  const displayRowCount = filteredRowIndices
    ? filteredRowIndices.length
    : rowCount;

  const gridColumns = useMemo<GridColumn[]>(
    () =>
      columns.map((c) => ({
        id: c.columnId,
        title: c.enricherType ? `⚡ ${c.displayName}` : c.displayName,
        width:
          c.columnId === 'c6' || c.enricherType === 'tech_stack' ? 230 : 160,
      })),
    [columns]
  );

  const repaintRange = useCallback(
    (startRow: number, endRow: number) => {
      const editor = gridRef.current;
      if (!editor) return;
      const cells: Array<{ cell: Item }> = [];
      for (let r = startRow; r <= Math.min(endRow, displayRowCount - 1); r++) {
        for (let c = 0; c < columns.length; c++) {
          cells.push({ cell: [c, r] });
        }
      }
      if (cells.length > 0) {
        editor.updateCells(cells);
      }
    },
    [columns.length, displayRowCount]
  );

  useImperativeHandle(
    ref,
    () => ({
      scrollToRow(rowIndex: number) {
        const clamped = Math.max(0, Math.min(rowIndex, displayRowCount - 1));
        gridRef.current?.scrollTo(0, clamped, 'vertical', 0, 0, {
          vAlign: 'start',
        });
        void cache.ensureBlock(clamped, (s, e) => repaintRange(s, e));
        onViewportChange(clamped, Math.min(clamped + 199, displayRowCount - 1));
      },
      repaintRows(rowIndices: number[]) {
        const editor = gridRef.current;
        if (!editor || rowIndices.length === 0) return;
        const cells: Array<{ cell: Item }> = [];
        for (const r of rowIndices) {
          for (let c = 0; c < columns.length; c++) {
            cells.push({ cell: [c, r] });
          }
        }
        editor.updateCells(cells);
      },
    }),
    [cache, columns.length, displayRowCount, onViewportChange, repaintRange]
  );

  const getCellContent = useCallback(
    ([colIdx, viewRowIdx]: Item): GridCell => {
      const col = columns[colIdx];
      if (!col) {
        return {
          kind: GridCellKind.Text,
          data: '',
          displayData: '',
          allowOverlay: false,
        };
      }

      const actualRowIdx = filteredRowIndices
        ? filteredRowIndices[viewRowIdx]
        : viewRowIdx;
      const row = cache.getRow(actualRowIdx);

      if (!row) {
        // Trigger lazy 200-row block fetch on miss
        void cache.ensureBlock(actualRowIdx, () => {
          const { start, end } = lastRangeRef.current;
          repaintRange(start, end);
        });
        return {
          kind: GridCellKind.Loading,
          allowOverlay: false,
          skeletonWidth: 80,
        };
      }

      const state = row.cellStates[col.columnId];
      const rawVal = row.cells[col.columnId];

      // Edge Case #9: DNC / GDPR opt-out visual badge (0 credits charged)
      if (state === 'RESTRICTED') {
        return {
          kind: GridCellKind.Text,
          data: 'RESTRICTED',
          displayData: '🔒 RESTRICTED (DNC)',
          allowOverlay: false,
          themeOverride: {
            bgCell: '#2d1b22',
            textDark: '#fda4af',
          },
        };
      }

      // Edge Case #7: Input changed -> dependent enriched column marked STALE
      if (state === 'STALE') {
        return {
          kind: GridCellKind.Text,
          data: String(rawVal ?? ''),
          displayData: `⏳ STALE (${formatCellValue(rawVal, col)})`,
          allowOverlay: false,
          themeOverride: {
            bgCell: '#2e2412',
            textDark: '#fcd34d',
          },
        };
      }

      if (col.dataType === 'boolean') {
        return {
          kind: GridCellKind.Boolean,
          data: Boolean(rawVal),
          allowOverlay: false,
        };
      }

      const display = formatCellValue(rawVal, col);
      return {
        kind: GridCellKind.Text,
        data: rawVal === null || rawVal === undefined ? '' : String(rawVal),
        displayData: display,
        allowOverlay: true,
        themeOverride:
          state === 'DONE' && col.enricherType
            ? { bgCell: '#0f2922', textDark: '#6ee7b7' }
            : undefined,
      };
    },
    [cache, columns, filteredRowIndices, repaintRange]
  );

  // Optimistic UI inline cell edit with automatic rollback on API failure
  const onCellEdited = useCallback(
    async ([colIdx, viewRowIdx]: Item, newValue: EditableGridCell) => {
      const col = columns[colIdx];
      if (!col || newValue.kind !== GridCellKind.Text) return;

      const actualRowIdx = filteredRowIndices
        ? filteredRowIndices[viewRowIdx]
        : viewRowIdx;
      const row = cache.getRow(actualRowIdx);
      if (!row) return;

      const parsedVal: CellValue =
        col.dataType === 'number'
          ? Number(newValue.data) || 0
          : newValue.data;

      // 1. Apply optimistically in LRU cache for 0ms perceived latency
      const rollback = cache.optimisticEdit(actualRowIdx, col.columnId, parsedVal);
      gridRef.current?.updateCells([{ cell: [colIdx, viewRowIdx] }]);

      try {
        const res = await fetch(`/api/sheets/${sheetId}/rows/${row.rowId}`, {
          method: 'PATCH',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ cells: { [col.columnId]: parsedVal } }),
        });
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const json = (await res.json()) as {
          version: number;
          staleColumnIds: string[];
        };
        onCellCommitted(json.version);
        if (json.staleColumnIds.length > 0) {
          onToast(
            `Marked ${json.staleColumnIds.join(', ')} STALE & triggered P1 re-enrich`
          );
        }
      } catch (err) {
        // 2. Roll back optimistic edit on failure!
        rollback?.();
        gridRef.current?.updateCells([{ cell: [colIdx, viewRowIdx] }]);
        onToast(`Edit failed — rolled back (${String(err)})`);
      }
    },
    [cache, columns, filteredRowIndices, onCellCommitted, onToast, sheetId]
  );

  const onVisibleRegionChanged = useCallback(
    (range: Rectangle) => {
      const start = Math.max(0, range.y);
      const end = Math.min(displayRowCount - 1, range.y + range.height + 20);
      lastRangeRef.current = { start, end };

      const actualStart = filteredRowIndices
        ? (filteredRowIndices[start] ?? 0)
        : start;
      const actualEnd = filteredRowIndices
        ? (filteredRowIndices[end] ?? actualStart + 50)
        : end;

      // Prefetch current and next 200-row blocks smoothly
      void cache.ensureBlock(actualStart, () => repaintRange(start, end));
      void cache.ensureBlock(actualEnd, () => repaintRange(start, end));
      onViewportChange(actualStart, actualEnd);
    },
    [cache, displayRowCount, filteredRowIndices, onViewportChange, repaintRange]
  );

  return (
    <div className="grid-container">
      <DataEditor
        ref={gridRef}
        width="100%"
        height="100%"
        columns={gridColumns}
        rows={displayRowCount}
        getCellContent={getCellContent}
        onCellEdited={onCellEdited}
        onVisibleRegionChanged={onVisibleRegionChanged}
        onColumnMoved={(from, to) => void onColumnReorder(from, to)}
        smoothScrollX
        smoothScrollY
        rowMarkers="number"
        theme={{
          accentColor: '#6366f1',
          bgCell: '#0f172a',
          bgCellMedium: '#131c31',
          bgHeader: '#1e293b',
          bgHeaderHasFocus: '#334155',
          bgHeaderHovered: '#273549',
          textDark: '#e2e8f0',
          textMedium: '#94a3b8',
          textLight: '#64748b',
          textHeader: '#f1f5f9',
          borderColor: '#1e293b',
        }}
      />
    </div>
  );
});

function formatCellValue(val: CellValue | undefined, col: SheetColumn): string {
  if (val === null || val === undefined || val === '') return '';
  if (col.enricherType === 'annual_revenue' && typeof val === 'number') {
    return `$${(val / 1_000_000).toFixed(1)}M`;
  }
  if (col.enricherType === 'employee_count' && typeof val === 'number') {
    return val.toLocaleString();
  }
  return String(val);
}
