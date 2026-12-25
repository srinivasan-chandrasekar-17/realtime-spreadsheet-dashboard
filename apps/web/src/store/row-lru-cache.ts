import type { CellState, CellValue, SheetRow } from '@rsd/shared';

const BLOCK_SIZE = 200;
const MAX_CACHED_BLOCKS = 25; // Max ~5,000 rows in browser RAM (<10 MB) even for a 200k-row sheet

/**
 * 200-Row LRU Block Cache for 60 FPS Virtual Scrolling across 200,000 rows.
 *
 * WHY LRU Block Cache?
 * Loading 200k JS row objects into browser memory consumes ~400+ MB and causes GC frame drops.
 * Keeping only the 25 most recently visited 200-row blocks (~5,000 rows) keeps memory <10 MB
 * while allowing instant canvas repaints on scroll and live ENRICH_PATCH updates.
 */
export class RowLruCache {
  private readonly blocks = new Map<number, Map<number, SheetRow>>();
  private readonly rowIdToIndex = new Map<string, number>();
  private readonly inFlight = new Set<number>();

  constructor(private readonly sheetId: string) {}

  getRow(rowIndex: number): SheetRow | undefined {
    const blockId = Math.floor(rowIndex / BLOCK_SIZE);
    const block = this.blocks.get(blockId);
    if (!block) return undefined;

    // Touch LRU: move block to most-recently-used position
    this.blocks.delete(blockId);
    this.blocks.set(blockId, block);
    return block.get(rowIndex);
  }

  getRowIndexById(rowId: string): number | undefined {
    return this.rowIdToIndex.get(rowId);
  }

  clear(): void {
    this.blocks.clear();
    this.rowIdToIndex.clear();
    this.inFlight.clear();
  }

  /** Lazily fetches a 200-row block from Postgres via GET /api/sheets/:id/rows?start=&limit=200. */
  async ensureBlock(
    rowIndex: number,
    onLoaded: (startIndex: number, endIndex: number) => void
  ): Promise<void> {
    const blockId = Math.floor(rowIndex / BLOCK_SIZE);
    if (this.blocks.has(blockId) || this.inFlight.has(blockId)) return;

    this.inFlight.add(blockId);
    const start = blockId * BLOCK_SIZE;
    try {
      const res = await fetch(
        `/api/sheets/${this.sheetId}/rows?start=${start}&limit=${BLOCK_SIZE}`
      );
      if (!res.ok) return;
      const data = (await res.json()) as { rows: SheetRow[] };

      const blockMap = new Map<number, SheetRow>();
      for (const row of data.rows) {
        blockMap.set(row.rowIndex, row);
        this.rowIdToIndex.set(row.rowId, row.rowIndex);
      }

      // Evict least-recently-used block if over capacity
      if (this.blocks.size >= MAX_CACHED_BLOCKS) {
        const oldestBlockId = this.blocks.keys().next().value;
        if (oldestBlockId !== undefined) {
          const evicted = this.blocks.get(oldestBlockId);
          if (evicted) {
            for (const r of evicted.values()) {
              this.rowIdToIndex.delete(r.rowId);
            }
          }
          this.blocks.delete(oldestBlockId);
        }
      }

      this.blocks.set(blockId, blockMap);
      onLoaded(start, start + BLOCK_SIZE - 1);
    } finally {
      this.inFlight.delete(blockId);
    }
  }

  /**
   * Applies a live WebSocket `ENRICH_PATCH` or `/deltas` update directly into cached blocks.
   * Returns the affected `rowIndex` if the row is currently cached (so Glide Canvas can repaint it).
   */
  applyPatch(
    rowId: string,
    cells: Record<string, CellValue>,
    cellStates: Record<string, CellState>,
    version: number
  ): number | null {
    const rowIndex = this.rowIdToIndex.get(rowId);
    if (rowIndex === undefined) return null;

    const row = this.getRow(rowIndex);
    if (!row) return null;

    row.cells = { ...row.cells, ...cells };
    row.cellStates = { ...row.cellStates, ...cellStates };
    row.version = Math.max(row.version, version);
    return rowIndex;
  }

  /**
   * Optimistic UI Update with Rollback (SOLID):
   * Immediately updates the cached cell for instant 0ms UI feedback, returning a `rollback()` fn
   * in case the backend PATCH fails.
   */
  optimisticEdit(
    rowIndex: number,
    columnId: string,
    newValue: CellValue
  ): (() => void) | null {
    const row = this.getRow(rowIndex);
    if (!row) return null;
    const prevValue = row.cells[columnId];
    row.cells = { ...row.cells, [columnId]: newValue };
    return () => {
      row.cells = { ...row.cells, [columnId]: prevValue };
    };
  }
}
