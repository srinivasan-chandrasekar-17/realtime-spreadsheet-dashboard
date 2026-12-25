import type {
  EnricherType,
  LiveCellPatchEvent,
  SheetRow,
  WsClientMessage,
  WsServerMessage,
} from '@rsd/shared';

export type WsStatus = 'connecting' | 'connected' | 'reconnecting';

export interface WsStoreCallbacks {
  onStatusChange: (status: WsStatus) => void;
  onPatches: (patches: LiveCellPatchEvent[], latestVersion: number) => void;
  onFullCacheInvalidate: () => void;
}

/**
 * Observer Pattern (SOLID) WebSocket Store:
 * - Subscribes to 150ms coalesced `ENRICH_PATCH` frames
 * - Emits `VIEWPORT_JUMP` over WS when user scrolls mid-backfill (Edge Case #1)
 * - Auto-reconnects with exponential backoff and calls `/deltas?since_version=X` (Edge Case #10)
 */
export class SheetWsClient {
  private ws: WebSocket | null = null;
  private closedManually = false;
  private retryAttempt = 0;
  private lastVersion: number;
  private hasConnectedOnce = false;

  constructor(
    private readonly sheetId: string,
    initialVersion: number,
    private readonly callbacks: WsStoreCallbacks
  ) {
    this.lastVersion = initialVersion;
  }

  connect(): void {
    this.closedManually = false;
    this.callbacks.onStatusChange(
      this.hasConnectedOnce ? 'reconnecting' : 'connecting'
    );

    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const url = `${protocol}//${window.location.host}/ws`;
    const ws = new WebSocket(url);
    this.ws = ws;

    ws.onopen = () => {
      const wasReconnect = this.hasConnectedOnce;
      this.hasConnectedOnce = true;
      this.retryAttempt = 0;
      this.callbacks.onStatusChange('connected');
      this.send({ type: 'SUBSCRIBE', sheetId: this.sheetId });

      // Edge Case #10: Catch up missed mutations while disconnected
      if (wasReconnect) {
        void this.catchUpDeltas();
      }
    };

    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(String(event.data)) as WsServerMessage;
        if (msg.type === 'ENRICH_PATCH' && msg.sheetId === this.sheetId) {
          this.lastVersion = Math.max(this.lastVersion, msg.latestVersion);
          this.callbacks.onPatches(msg.patches, msg.latestVersion);
        }
      } catch {
        // ignore malformed frame
      }
    };

    ws.onclose = () => {
      if (this.closedManually) return;
      this.callbacks.onStatusChange('reconnecting');
      const delay = Math.min(10_000, 500 * 2 ** this.retryAttempt++);
      setTimeout(() => this.connect(), delay);
    };
  }

  disconnect(): void {
    this.closedManually = true;
    this.ws?.close();
    this.ws = null;
  }

  /** Edge Case #1: Immediately trigger P0 Fast-Lane enrichment for the visible viewport. */
  sendViewportJump(params: {
    startIndex: number;
    endIndex: number;
    jobId: string;
    columnId: string;
    enricherType: EnricherType;
  }): void {
    this.send({
      type: 'VIEWPORT_JUMP',
      sheetId: this.sheetId,
      ...params,
    });
  }

  updateVersion(version: number): void {
    this.lastVersion = Math.max(this.lastVersion, version);
  }

  private async catchUpDeltas(): Promise<void> {
    try {
      const res = await fetch(
        `/api/sheets/${this.sheetId}/deltas?since_version=${this.lastVersion}&limit=2000`
      );
      if (!res.ok) return;
      const data = (await res.json()) as {
        currentVersion: number;
        count: number;
        deltas: SheetRow[];
      };

      // If too many rows changed while offline, invalidate LRU cache & reload visible slice cleanly
      if (data.count >= 2000) {
        this.lastVersion = data.currentVersion;
        this.callbacks.onFullCacheInvalidate();
        return;
      }

      if (data.deltas.length > 0) {
        const patches: LiveCellPatchEvent[] = data.deltas.map((r) => ({
          sheetId: r.sheetId,
          rowId: r.rowId,
          cells: r.cells,
          cellStates: r.cellStates,
          version: r.version,
        }));
        this.lastVersion = Math.max(this.lastVersion, data.currentVersion);
        this.callbacks.onPatches(patches, this.lastVersion);
      }
    } catch {
      // will retry on next reconnect
    }
  }

  private send(msg: WsClientMessage): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }
}
