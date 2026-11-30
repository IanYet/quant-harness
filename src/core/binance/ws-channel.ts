type BunWebSocket = WebSocket & { ping?: (data?: string | Uint8Array) => void; terminate?: () => void };

export interface WsChannelOptions {
  pingIntervalMs?: number;
  idleTimeoutMs?: number;
  connectTimeoutMs?: number;
  reconnectDelaysMs?: readonly number[];
}

export class WsChannel {
  private socket?: BunWebSocket;
  private candidate?: BunWebSocket;
  private replacing?: ReturnType<typeof setTimeout>;
  private reconnect?: ReturnType<typeof setTimeout>;
  private heartbeat?: ReturnType<typeof setInterval>;
  private streams = new Set<string>();
  private active = new Set<string>();
  private counter = 0;
  private attempt = 0;
  private closed = false;
  private _lastActivityAt = 0;
  private readonly pingIntervalMs: number;
  private readonly idleTimeoutMs: number;
  private readonly connectTimeoutMs: number;
  private readonly reconnectDelaysMs: readonly number[];

  constructor(
    private readonly url: string,
    private readonly onFrame: (stream: string, data: unknown) => void,
    private readonly onReady?: () => void,
    private readonly onDown?: () => void,
    opts: WsChannelOptions = {},
  ) {
    this.pingIntervalMs = opts.pingIntervalMs ?? 20_000;
    this.idleTimeoutMs = opts.idleTimeoutMs ?? 45_000;
    this.connectTimeoutMs = opts.connectTimeoutMs ?? 10_000;
    this.reconnectDelaysMs = opts.reconnectDelaysMs ?? [1000, 2000, 5000, 15_000];
  }

  get lastActivityAt() { return this._lastActivityAt; }
  get connected() { return this.socket?.readyState === WebSocket.OPEN; }

  set(streams: Iterable<string>) {
    if (this.closed) return;
    this.streams = new Set(streams);
    if (!this.streams.size) {
      this.sync();
      this.disconnect();
      return;
    }
    this.sync();
    if (!this.socket && !this.candidate && !this.reconnect) this.connect();
  }

  private sync() {
    if (this.socket?.readyState !== WebSocket.OPEN) return;
    const add = [...this.streams].filter(stream => !this.active.has(stream));
    const del = [...this.active].filter(stream => !this.streams.has(stream));
    for (const [method, params] of [["UNSUBSCRIBE", del], ["SUBSCRIBE", add]] as const) {
      if (params.length) this.socket.send(JSON.stringify({ method, params, id: ++this.counter }));
    }
    this.active = new Set(this.streams);
  }

  private forceClose(ws: BunWebSocket) {
    try { ws.close(); } catch {}
    try { ws.terminate?.(); } catch {}
  }

  private startHeartbeat(ws: BunWebSocket) {
    clearInterval(this.heartbeat);
    const checkEvery = Math.max(50, Math.min(this.pingIntervalMs, Math.floor(this.idleTimeoutMs / 2)));
    let lastPing = Date.now();
    this.heartbeat = setInterval(() => {
      if (this.socket !== ws || ws.readyState !== WebSocket.OPEN) {
        clearInterval(this.heartbeat);
        return;
      }
      const now = Date.now();
      if (now - this._lastActivityAt > this.idleTimeoutMs) {
        console.warn("Binance WS idle timeout, reconnecting", this.url);
        this.forceClose(ws);
        return;
      }
      if (now - lastPing >= this.pingIntervalMs) {
        lastPing = now;
        try { ws.ping?.(); } catch { this.forceClose(ws); }
      }
    }, checkEvery);
    this.heartbeat.unref?.();
  }

  private connect() {
    if (this.closed || !this.streams.size || this.candidate) return;
    const next = new WebSocket(this.url) as BunWebSocket;
    this.candidate = next;
    const timeout = setTimeout(() => this.forceClose(next), this.connectTimeoutMs);

    next.addEventListener("pong", () => {
      if (this.socket === next) this._lastActivityAt = Date.now();
    });

    next.onopen = () => {
      clearTimeout(timeout);
      if (this.candidate !== next) return this.forceClose(next);
      const old = this.socket;
      this.socket = next;
      this.candidate = undefined;
      this._lastActivityAt = Date.now();
      this.active.clear();
      this.attempt = 0;
      this.sync();
      old?.close();
      this.startHeartbeat(next);
      clearTimeout(this.replacing);
      this.replacing = setTimeout(() => this.connect(), 23 * 3600_000 + 50 * 60_000);
      this.onReady?.();
    };

    next.onmessage = message => {
      if (this.socket !== next) return;
      this._lastActivityAt = Date.now();
      if (typeof message.data !== "string") return;
      try {
        const frame = JSON.parse(message.data) as { stream?: string; data?: unknown; code?: number };
        if (frame.code !== undefined) {
          console.warn("Binance WS subscription rejected", this.url, frame.code);
          this.attempt = Math.max(this.attempt, 2);
          next.close();
        } else if (frame.stream && this.streams.has(frame.stream)) {
          this.onFrame(frame.stream, frame.data);
        }
      } catch (error) {
        console.warn("Invalid Binance market frame", (error as Error).message);
      }
    };

    next.onerror = () => next.close();
    next.onclose = () => {
      clearTimeout(timeout);
      const ready = this.socket === next;
      if (this.candidate === next) this.candidate = undefined;
      else if (!ready) return;
      if (ready) {
        clearInterval(this.heartbeat);
        this.heartbeat = undefined;
        this.socket = undefined;
        this.onDown?.();
      }
      if (!this.closed && this.streams.size) {
        const delay = this.reconnectDelaysMs[Math.min(this.attempt++, this.reconnectDelaysMs.length - 1)];
        clearTimeout(this.reconnect);
        this.reconnect = setTimeout(() => { this.reconnect = undefined; this.connect(); }, delay);
      }
    };
  }

  private disconnect() {
    clearTimeout(this.reconnect);
    clearTimeout(this.replacing);
    clearInterval(this.heartbeat);
    this.reconnect = this.replacing = this.heartbeat = undefined;
    const sockets = [this.socket, this.candidate];
    this.socket = this.candidate = undefined;
    this.active.clear();
    for (const socket of sockets) socket?.close();
  }

  close() {
    this.closed = true;
    this.streams.clear();
    this.disconnect();
  }
}
