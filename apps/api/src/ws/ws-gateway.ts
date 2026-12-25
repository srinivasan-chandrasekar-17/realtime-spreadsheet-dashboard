import type { Redis } from 'ioredis';
import type { WebSocket } from 'ws';
import type {
  LiveCellPatchEvent,
  WsClientMessage,
  WsServerMessage,
} from '@rsd/shared';
import type { ApiEnrichProducer } from '../kafka/api-enrich-producer.js';

const BATCH_WINDOW_MS = 150;

/**
 * WebSocket Gateway + Redis Pub/Sub Fan-Out + 150ms `ENRICH_PATCH` Coalescing Batcher.
 *
 * WHY 150ms batching instead of forwarding every single cell update immediately?
 * During a 200k-row enrichment, workers emit thousands of cell updates per second.
 * Sending 5,000 tiny WS frames/sec stalls the browser's main thread and drops Canvas FPS.
 * Coalescing updates per (sheetId, rowId) into ONE `ENRICH_PATCH` frame every 150ms (~6.6 fps)
 * keeps Glide Data Grid scrolling smoothly at 60 FPS!
 */
export class WsGateway {
  private readonly sheetSockets = new Map<string, Set<WebSocket>>();
  private readonly socketSheet = new Map<WebSocket, string>();
  private readonly pendingPatches = new Map<
    string,
    Map<string, LiveCellPatchEvent>
  >();
  private flushTimer: NodeJS.Timeout | null = null;
  public framesSent = 0;
  public patchesCoalesced = 0;

  constructor(
    private readonly redisSub: Redis,
    private readonly enrichProducer: ApiEnrichProducer
  ) {}

  async start(): Promise<void> {
    // Dedicated Redis subscriber connection receives live updates from ALL worker pods
    await this.redisSub.psubscribe('sheet:updates:*');
    this.redisSub.on('pmessage', (_pattern, _channel, message) => {
      try {
        const ev = JSON.parse(message) as LiveCellPatchEvent;
        this.bufferPatch(ev);
      } catch {
        // ignore malformed pub/sub message
      }
    });

    this.flushTimer = setInterval(() => {
      this.flushAllSheets();
    }, BATCH_WINDOW_MS);
  }

  async stop(): Promise<void> {
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    this.flushAllSheets();
    await this.redisSub.punsubscribe('sheet:updates:*');
  }

  /** Attaches a newly connected Fastify WebSocket client. */
  handleConnection(socket: WebSocket): void {
    socket.on('message', (raw) => {
      void this.onClientMessage(socket, raw.toString());
    });

    socket.on('close', () => {
      this.unsubscribeSocket(socket);
    });
  }

  private async onClientMessage(socket: WebSocket, raw: string): Promise<void> {
    let msg: WsClientMessage;
    try {
      msg = JSON.parse(raw) as WsClientMessage;
    } catch {
      return;
    }

    if (msg.type === 'PING') {
      this.send(socket, { type: 'PONG', ts: Date.now() });
      return;
    }

    if (msg.type === 'SUBSCRIBE') {
      this.subscribeSocket(socket, msg.sheetId);
      this.send(socket, { type: 'SUBSCRIBED', sheetId: msg.sheetId });
      return;
    }

    // Edge Case #1: User scroll-jumped to row 110,000 mid-backfill -> fire P0 Fast Lane (<1s SLA)
    if (
      msg.type === 'VIEWPORT_JUMP' &&
      msg.jobId &&
      msg.columnId &&
      msg.enricherType
    ) {
      await this.enrichProducer.enqueueViewportP0({
        jobId: msg.jobId,
        tenantId: 'tenant-acme',
        sheetId: msg.sheetId,
        columnId: msg.columnId,
        enricherType: msg.enricherType,
        startIndex: msg.startIndex,
        endIndex: msg.endIndex,
        expiresAt: Date.now() + 5_000,
      });
    }
  }

  private subscribeSocket(socket: WebSocket, sheetId: string): void {
    this.unsubscribeSocket(socket);
    let set = this.sheetSockets.get(sheetId);
    if (!set) {
      set = new Set();
      this.sheetSockets.set(sheetId, set);
    }
    set.add(socket);
    this.socketSheet.set(socket, sheetId);
  }

  private unsubscribeSocket(socket: WebSocket): void {
    const prevSheet = this.socketSheet.get(socket);
    if (!prevSheet) return;
    this.socketSheet.delete(socket);
    const set = this.sheetSockets.get(prevSheet);
    if (set) {
      set.delete(socket);
      if (set.size === 0) this.sheetSockets.delete(prevSheet);
    }
  }

  private bufferPatch(ev: LiveCellPatchEvent): void {
    if (!this.sheetSockets.has(ev.sheetId)) return;

    let rowMap = this.pendingPatches.get(ev.sheetId);
    if (!rowMap) {
      rowMap = new Map();
      this.pendingPatches.set(ev.sheetId, rowMap);
    }

    const existing = rowMap.get(ev.rowId);
    if (existing) {
      // Merge multiple column updates on the same row within the 150ms window
      Object.assign(existing.cells, ev.cells);
      Object.assign(existing.cellStates, ev.cellStates);
      existing.version = Math.max(existing.version, ev.version);
    } else {
      rowMap.set(ev.rowId, {
        ...ev,
        cells: { ...ev.cells },
        cellStates: { ...ev.cellStates },
      });
    }
    this.patchesCoalesced++;
  }

  private flushAllSheets(): void {
    for (const [sheetId, rowMap] of this.pendingPatches.entries()) {
      if (rowMap.size === 0) continue;
      const sockets = this.sheetSockets.get(sheetId);
      if (!sockets || sockets.size === 0) {
        rowMap.clear();
        continue;
      }

      const patches = Array.from(rowMap.values());
      rowMap.clear();

      let latestVersion = 0;
      for (const p of patches) {
        if (p.version > latestVersion) latestVersion = p.version;
      }

      const frame: WsServerMessage = {
        type: 'ENRICH_PATCH',
        sheetId,
        patches,
        latestVersion,
        sentAt: Date.now(),
      };
      const serialized = JSON.stringify(frame);

      for (const sock of sockets) {
        if (sock.readyState === sock.OPEN) {
          sock.send(serialized);
          this.framesSent++;
        }
      }
    }
  }

  private send(socket: WebSocket, msg: WsServerMessage): void {
    if (socket.readyState === socket.OPEN) {
      socket.send(JSON.stringify(msg));
    }
  }
}
