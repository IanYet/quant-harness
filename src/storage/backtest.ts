import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import type {
  BookTicker, CheckpointEnvelope, ExchangeSymbolInfo, FundingRate, Kline, KlineInterval,
  MarketEvent, MarkPrice, OpenOrder, OrderParams, OrderRef, TradeAction, TradeFillEvent, AlgoOrderEvent,
} from "@quant/tools";
import type { SdkRuntimeBackend } from "../../packages/tools/runtime-registry";
import { registerInProcessRuntime, unregisterInProcessRuntime } from "../../packages/tools/runtime-registry";
import type { HarnessConfig } from "../shared/config";
import { socketPath } from "../shared/config";
import { AGGREGATES, MINUTE, MinuteBars } from "../shared/bars";
import type { BusEvent } from "../shared/events";
import { matches } from "../shared/events";
import { bad, Fault, flag, integer, missing, num, record, str, stringList, SYMBOL } from "../shared/http";
import { projectRoot } from "../shared/script-builder";
import { call, withQuery } from "../shared/uds";
import { legs } from "../core/gateway";
import { reference, selection } from "../core/orders";
import { normalizeOrder } from "../core/risk";
import type { Storage } from "./db";
import type { HistoryBackfill } from "./history-backfill";
import { readFunding, readKlines, readLiquidations } from "./queries";
import { ReplayBook, type ReplayBookSettings } from "./replay-book";
import type { StrategyRegistry } from "./strategy-registry";

type Action =
  | { ts: number; funding: FundingRate }
  | { ts: number; bar: Kline; mark?: Kline; bid?: number | null; ask?: number | null }
  | { ts: number; archived: { topic: "market.mark_price" | "market.liquidation"; payload: Record<string, unknown> } };

type Sub = {
  id: string;
  filter: (event: BusEvent) => boolean;
  queue: BusEvent[];
  waiting?: { good: (value: BusEvent | null) => void; bad: (error: unknown) => void };
  closed: boolean;
};

export interface InProcessReplayOptions {
  runId: string;
  start: number;
  symbols: string[];
  settings: ReplayBookSettings;
  spreadBps: number;
  actions: Action[];
  storage: Storage;
  history: HistoryBackfill;
}

export class InProcessReplay {
  private _now: number;
  private eventSeq = 0;
  private cursor = 0;
  private checkpoint: CheckpointEnvelope<unknown> | null = null;
  private stateVersion = 0;
  private readonly bars = new MinuteBars();
  private readonly latest = new Map<string, Kline>();
  private readonly latestBook = new Map<string, BookTicker>();
  private readonly marks = new Map<string, Kline>();
  private readonly metricsAt = new Map<string, MarkPrice>();
  private readonly subscribers = new Map<string, Sub>();
  private batch: BusEvent[] = [];
  private error?: unknown;
  private scheduled = false;
  private closed = false;
  private completedByScript = false;
  private completionSummary: unknown = null;
  private pendingAsyncOps = 0;
  private seen = 0;
  readonly book: ReplayBook;
  private handoverCb?: () => void | Promise<void>;

  constructor(private readonly opts: InProcessReplayOptions) {
    this._now = opts.start - 1;
    this.book = new ReplayBook(opts.settings, (topic, payload) => this.emit(topic, payload));
    for (const ticker of opts.symbols) {
      const previous = readKlines(opts.storage, ticker, "1m", Math.max(0, opts.start - 1440 * MINUTE), this._now);
      for (const bar of previous) this.bars.add(bar);
      if (previous.length) {
        const last = previous[previous.length - 1];
        this.latest.set(ticker, last);
        this.latestBook.set(ticker, this.deriveBook(last));
      }
    }
  }

  get now() { return this._now; }
  get finished() { return (this.cursor >= this.opts.actions.length || this.completedByScript) && !this.error; }
  get completed() { return this.completedByScript; }
  get summary() { return this.completionSummary; }
  get failure() { return this.error; }
  metrics() { return { bars: this.seen, completed: this.completedByScript, ...this.book.metrics() }; }

  private deriveBook(bar: Kline, bid?: number | null, ask?: number | null): BookTicker {
    const half = (this.opts.spreadBps / 10_000) / 2;
    const b = bid && bid > 0 ? bid : bar.c * (1 - half);
    const a = ask && ask >= b ? ask : bar.c * (1 + half);
    return { symbol: bar.symbol, bid: b, ask: a, bidQty: Math.max(1, bar.v / 60), askQty: Math.max(1, bar.v / 60), last: bar.c, eventTs: bar.closeTime };
  }

  private emit(topic: string, payload: Record<string, unknown>, source = "backtest") {
    this.batch.push({ seq: ++this.eventSeq, ts: this._now, topic, source, payload });
  }

  private ticker(raw: unknown) {
    const value = str(raw ?? this.opts.symbols[0], "symbol", SYMBOL);
    if (!this.opts.symbols.includes(value)) bad("Symbol is outside the replay universe");
    return value;
  }

  private schedule() {
    if (this.scheduled || this.closed) return;
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      try { this.pump(); } catch (error) { this.close(error); }
    });
  }

  /**
   * Deadlock-free multi-stream event pump:
   * - Waits while any async SDK op (`pendingAsyncOps > 0`) is in flight.
   * - Advances clock whenever at least ONE active subscriber is awaiting its next event,
   *   delivering matched events to ALL matching subscribers without requiring global lockstep.
   */
  private pump() {
    if (this.closed || this.pendingAsyncOps > 0) return;
    for (let quota = 0; quota < 256; quota++) {
      const subs = [...this.subscribers.values()].filter(sub => !sub.closed);
      if (!subs.length) return;
      const anyWaiting = subs.some(sub => sub.waiting !== undefined);
      if (!anyWaiting) return;

      // Flush any already-queued items to waiting subscribers first.
      let flushed = false;
      for (const sub of subs) {
        if (sub.waiting && sub.queue.length) {
          const next = sub.queue.shift()!;
          const waiter = sub.waiting;
          sub.waiting = undefined;
          waiter.good(next);
          flushed = true;
        }
      }
      if (flushed) {
        this.schedule();
        return;
      }

      if (this.cursor >= this.opts.actions.length) {
        for (const sub of subs) {
          if (sub.waiting) { sub.waiting.good(null); sub.waiting = undefined; }
        }
        return;
      }

      this._now = this.opts.actions[this.cursor].ts;
      this.batch = [];
      while (this.opts.actions[this.cursor]?.ts === this._now) {
        const action = this.opts.actions[this.cursor++];
        if ("funding" in action) {
          this.book.settleFunding(action.funding);
        } else if ("archived" in action) {
          const { topic, payload } = action.archived;
          if (topic === "market.mark_price") this.metricsAt.set(String(payload.symbol), payload as unknown as MarkPrice);
          this.emit(topic, payload, "binance.mainnet");
        } else {
          this.seen++;
          this.book.advance(action.bar, action.mark);
          this.latest.set(action.bar.symbol, action.bar);
          if (action.mark) this.marks.set(action.bar.symbol, action.mark);
          const book = this.deriveBook(action.bar, action.bid, action.ask);
          this.latestBook.set(action.bar.symbol, book);
          this.emit("market.book_ticker", { ...book }, "binance.mainnet");
          this.emit("market.kline", { ...action.bar }, "binance.mainnet");
          for (const agg of this.bars.add(action.bar)) this.emit("market.kline", { ...agg }, "binance.mainnet");
        }
      }

      let delivered = false;
      for (const sub of subs) {
        const matched = this.batch.filter(sub.filter);
        if (!matched.length) continue;
        sub.queue.push(...matched);
        if (sub.waiting) {
          const next = sub.queue.shift()!;
          const waiter = sub.waiting;
          sub.waiting = undefined;
          waiter.good(next);
          delivered = true;
        }
      }
      if (delivered) {
        this.schedule();
        return;
      }
    }
    this.schedule();
  }

  close(error?: unknown) {
    this.closed = true;
    if (error) this.error = error;
    for (const sub of this.subscribers.values()) {
      sub.closed = true;
      if (sub.waiting) {
        if (error) sub.waiting.bad(error);
        else sub.waiting.good(null);
        sub.waiting = undefined;
      }
    }
    this.subscribers.clear();
  }

  async finishHandover() {
    if (!this.completedByScript && !this.error && this.handoverCb) {
      await this.handoverCb();
    }
  }

  private async *subscribe<T>(topics: string[], opts: { symbols?: string[]; intervals?: string[] } = {}): AsyncGenerator<T> {
    const supported = ["market.kline", "market.book_ticker", "market.mark_price", "market.liquidation", "trade.order", "trade.fill", "trade.algo_order"];
    if (!topics.length || topics.some(topic => !supported.includes(topic))) {
      throw new Fault(422, "UNSUPPORTED_BACKTEST", "Subscription topic is not supported in backtest replay: " + topics.join(","));
    }
    // Lazy registration: only registers once iteration starts (first .next() call), preventing unused streams from stalling!
    const id = randomUUID();
    const sub: Sub = {
      id,
      queue: [],
      closed: false,
      filter: event => {
        const p = event.payload;
        return matches(event.topic, topics) &&
          (!opts.symbols || !p.symbol || opts.symbols.includes(String(p.symbol))) &&
          (!opts.intervals || !p.interval || opts.intervals.includes(String(p.interval)));
      },
    };
    this.subscribers.set(id, sub);
    try {
      for (;;) {
        if (this.error) throw this.error;
        if (sub.queue.length) {
          yield sub.queue.shift() as T;
          continue;
        }
        if (this.closed || this.completedByScript || this.cursor >= this.opts.actions.length) return;
        const next = await new Promise<BusEvent | null>((good, reject) => {
          sub.waiting = { good, bad: reject };
          this.schedule();
        });
        if (next === null) return;
        yield next as T;
      }
    } finally {
      sub.closed = true;
      this.subscribers.delete(id);
      this.schedule();
    }
  }

  private async tracked<T>(fn: () => Promise<T>): Promise<T> {
    this.pendingAsyncOps++;
    try { return await fn(); }
    finally {
      this.pendingAsyncOps--;
      if (this.pendingAsyncOps === 0) this.schedule();
    }
  }

  createBackend(): SdkRuntimeBackend {
    const self = this;
    const unsupported = (msg: string): never => { throw new Fault(422, "UNSUPPORTED_BACKTEST", msg); };

    return {
      mode: "backtest",
      runKind: "backtest",
      runId: this.opts.runId,
      accountId: "backtest",
      epoch: 0,
      capabilities: undefined,
      now: () => self._now,

      async marketSnapshot(symbol) {
        const view = (sym: string) => ({
          symbol: sym,
          book: self.latestBook.get(sym),
          kline: self.latest.get(sym),
          mark: self.metricsAt.get(sym) ?? (self.marks.get(sym) ? {
            symbol: sym,
            markPrice: self.marks.get(sym)!.c,
            indexPrice: self.marks.get(sym)!.c,
            fundingRate: 0,
            nextFundingTime: 0,
            eventTs: self.marks.get(sym)!.closeTime,
          } : undefined),
        });
        return symbol === "*"
          ? Object.fromEntries(self.opts.symbols.map(item => [item, view(item)]))
          : view(self.ticker(symbol));
      },

      marketWatch(topics, opts) {
        return self.subscribe<MarketEvent>(topics, { symbols: opts.symbols, intervals: opts.intervals });
      },

      marketKlines(interval: KlineInterval, opts) {
        return self.tracked(async () => {
          const cutoff = Math.min(opts.end, self._now);
          if (opts.start > cutoff) return [];
          const sym = self.ticker(opts.symbol);
          if (opts.start > 0 && (opts.backfill !== false || Object.hasOwn(AGGREGATES, interval))) {
            await self.opts.history.klines(sym, interval, opts.start, cutoff).catch(() => {});
          }
          return readKlines(self.opts.storage, sym, interval, opts.start, cutoff, opts.limit ?? 100_000);
        });
      },

      marketFundingRates(opts) {
        return self.tracked(async () => {
          const start = opts?.start ?? 0;
          const cutoff = Math.min(opts?.end ?? self._now, self._now);
          if (start > cutoff) return [];
          const sym = self.ticker(opts?.symbol);
          if (start > 0 && opts?.backfill) await self.opts.history.funding(sym, start, cutoff).catch(() => {});
          return readFunding(self.opts.storage, sym, start, cutoff, opts?.limit ?? 1000);
        });
      },

      async marketLiquidations(opts) {
        const start = opts?.start ?? 0;
        const cutoff = Math.min(opts?.end ?? self._now, self._now);
        if (start > cutoff) return [];
        const sym = self.ticker(opts?.symbol);
        return readLiquidations(self.opts.storage, sym, start, cutoff, opts?.limit ?? 100) as never;
      },

      async marketRest<T>(path: string, args?: Record<string, unknown>): Promise<T> {
        if (path === "exchange-info") {
          const rules = Object.values(self.opts.settings.symbolRules ?? {});
          const sym = args?.symbol ? String(args.symbol) : undefined;
          return (sym ? rules.filter(r => r.symbol === sym) : rules) as T;
        }
        if (path === "book-ticker") {
          const sym = args?.symbol ? self.ticker(args.symbol) : undefined;
          if (sym) return (self.latestBook.get(sym) ?? missing("No book ticker for " + sym)) as T;
          return [...self.latestBook.values()] as T;
        }
        return unsupported("REST endpoint " + path + " is unavailable in historical replay");
      },

      accountsList: () => unsupported("accounts.* is unavailable in backtest"),
      accountsState: () => unsupported("accounts.* is unavailable in backtest"),
      accountsFills: () => unsupported("accounts.* is unavailable in backtest"),
      accountsWatch: () => unsupported("accounts.* is unavailable in backtest"),

      async tradeOrder(action: TradeAction, params: OrderParams) {
        const order = normalizeOrder({ action, params }, self.opts.symbols[0]);
        self.ticker(order.symbol);
        return self.book.submit(order, self._now);
      },

      async tradeCancel(ref: OrderRef) {
        const list = selection(self.book.openOrders(), reference(ref as Record<string, unknown>));
        if (list.length !== 1) return list.length ? bad("Order reference is ambiguous") : missing("No matching replay order");
        return self.book.cancel(list[0], self._now);
      },

      async tradeCancelAll(opts) {
        const conditional = flag(opts?.includeConditional, "includeConditional");
        const list = self.book.openOrders().filter(order =>
          (!opts?.symbol || order.symbol === opts.symbol) && (conditional || order.kind === "STANDARD"));
        for (const order of list) self.book.cancel(order, self._now);
        const count = (kind: OpenOrder["kind"]) => list.filter(order => order.kind === kind).length;
        return { canceledStandard: count("STANDARD"), canceledConditional: count("CONDITIONAL") };
      },

      async tradePositions(symbol) {
        return symbol === "*" ? self.book.positions : legs(self.book.positions, self.ticker(symbol), self.book.leverages[self.ticker(symbol)]);
      },

      async tradeAccount() {
        return self.book.account();
      },

      async tradeSetLeverage(leverage, symbol) {
        const sym = self.ticker(symbol);
        const value = integer(leverage, "leverage", 1, 125);
        self.book.leverages[sym] = value;
        return { symbol: sym, leverage: value };
      },

      async tradeGetOrder(clientOrderId, symbol) {
        return self.book.get(self.ticker(symbol), str(clientOrderId, "clientOrderId"));
      },

      async tradeOpenOrders(opts) {
        const conditional = opts?.includeConditional ?? true;
        return self.book.openOrders().filter(order =>
          (!opts?.symbol || order.symbol === opts.symbol) && (conditional || order.kind === "STANDARD"));
      },

      tradeWatchFills(opts) {
        return self.subscribe<TradeFillEvent>(["trade.fill"], { symbols: opts?.symbol ? [opts.symbol] : undefined });
      },

      tradeWatchAlgoOrders(opts) {
        return self.subscribe<AlgoOrderEvent>(["trade.algo_order"], { symbols: opts?.symbol ? [opts.symbol] : undefined });
      },

      async notifySend() { return { queued: true }; },
      async agentsStartTask() { return { taskId: "backtest-noop", status: "skipped" }; },
      async agentsGetTask(taskId) { return { taskId, status: "skipped" }; },

      async stateLoad<T = Record<string, unknown>>() {
        return self.checkpoint as CheckpointEnvelope<T> | null;
      },

      async stateSave<T = Record<string, unknown>>(value: T, opts?: { schemaVersion?: number }) {
        if (value === undefined) bad("Checkpoint data is required");
        const stored: CheckpointEnvelope<T> = {
          namespace: "backtest",
          version: self.stateVersion + 1,
          epoch: 0,
          data: value,
          updatedAt: self._now,
          schemaVersion: integer(opts?.schemaVersion ?? 1, "schemaVersion", 1),
        };
        if (Buffer.byteLength(JSON.stringify(stored)) > 1024 * 1024) {
          throw new Fault(422, "CHECKPOINT_TOO_LARGE", "Checkpoint exceeds 1 MiB");
        }
        self.stateVersion++;
        self.checkpoint = stored;
        return stored;
      },

      onHandover(cb) { self.handoverCb = cb; },
      onStop() {},
      async complete(summary) {
        self.completedByScript = true;
        self.completionSummary = summary ?? null;
        self.close();
      },
    };
  }
}

export class Backtests {
  private count = 0;

  constructor(
    private readonly config: HarnessConfig,
    private readonly storage: Storage,
    private readonly history: HistoryBackfill,
    private readonly registry: StrategyRegistry,
  ) {}

  async run(input: Record<string, unknown>) {
    if (this.count >= 2) throw new Fault(429, "RATE_LIMITED", "Two backtests are already running");
    this.count++;
    try { return await this.runOne(input); } finally { this.count--; }
  }

  private async resolveSymbolRules(symbols: string[], provided: unknown): Promise<Record<string, ExchangeSymbolInfo>> {
    if (provided !== undefined) return record(provided) as Record<string, ExchangeSymbolInfo>;
    const rules: Record<string, ExchangeSymbolInfo> = {};
    try {
      const list = await call<ExchangeSymbolInfo[]>(
        socketPath(this.config.dataDir, "admin"),
        withQuery("/v1/market/rest/exchange-info", {}),
        { timeoutMs: 3000 },
      );
      for (const item of list) if (symbols.includes(item.symbol)) rules[item.symbol] = item;
    } catch {
      // Backtests can run purely offline against local timeseries.db when quant-core is not reachable.
    }
    return rules;
  }

  private async compileInProcess(source: Uint8Array, runId: string, tempDir: string): Promise<string> {
    const entry = join(tempDir, "strategy.ts");
    const outFile = join(tempDir, `run-${runId}.mjs`);
    await writeFile(entry, source);
    const registryModule = join(projectRoot, "packages/tools/runtime-registry.ts");

    const build = await Bun.build({
      entrypoints: [entry],
      root: tempDir,
      format: "esm",
      target: "bun",
      sourcemap: "none",
      external: [registryModule],
      plugins: [{
        name: "in-process-backtest-sdk",
        setup(builder) {
          builder.onResolve({ filter: /^@quant\/tools$/ }, () => ({ path: "quant-backtest-virtual", namespace: "quant-bt" }));
          builder.onLoad({ filter: /.*/, namespace: "quant-bt" }, () => ({
            loader: "ts",
            contents:
              `import { bindInProcessRuntime } from ${JSON.stringify(registryModule)};\n` +
              `const __sdk = bindInProcessRuntime(${JSON.stringify(runId)});\n` +
              `export const { market, accounts, trade, notify, agents, state, harness, QuantError } = __sdk;\n`,
          }));
        },
      }],
    });
    if (!build.success || build.outputs.length !== 1) {
      throw new Fault(422, "VALIDATION_FAILED", "Failed to compile strategy for in-process backtest");
    }
    await writeFile(outFile, await build.outputs[0].text());
    return outFile;
  }

  private async runOne(input: Record<string, unknown>) {
    const strategyId = input.strategyId === undefined ? undefined : str(input.strategyId, "strategyId");
    const draftPath = input.draftPath === undefined ? undefined : str(input.draftPath, "draftPath");
    if (Number(!!strategyId) + Number(!!draftPath) !== 1) bad("Specify one strategyId or draftPath");

    const start = integer(input.start, "start", 1);
    const end = integer(input.end, "end", start + 1, Date.now());
    const symbols = stringList(input.symbols ?? [this.config.defaultSymbol], "symbols", SYMBOL);
    if (!symbols.length || symbols.length * (end - start) / MINUTE > 100_000) {
      bad("Range exceeds 100,000 minute bars across all symbols");
    }

    const params = record(input.params ?? {});
    const symbolRules = await this.resolveSymbolRules(symbols, params.symbolRules);
    const spreadBps = num(params.spreadBps ?? 1, "spreadBps", 0, 500);
    const settings: ReplayBookSettings = {
      initialBalance: num(params.initialBalance ?? 10_000, "initialBalance", 0.01),
      makerFee: num(params.makerFee ?? 0.0002, "makerFee", 0, 0.1),
      takerFee: num(params.takerFee ?? 0.0005, "takerFee", 0, 0.1),
      slippageBps: num(params.slippageBps ?? 2, "slippageBps", 0, 1000),
      maintenanceMarginRate: num(params.maintenanceMarginRate ?? 0.004, "maintenanceMarginRate", 0.0001, 0.5),
      liquidationFeeRate: num(params.liquidationFeeRate ?? 0.005, "liquidationFeeRate", 0, 0.1),
      triggerProtect: Object.fromEntries(Object.entries(record(params.triggerProtect ?? {})).map(([ticker, value]) =>
        [str(ticker, "symbol", SYMBOL), num(value, "triggerProtect", 0, 1)])),
      symbolRules,
    };

    const resolved = await this.registry.resolveSource({ strategyId, draftPath });
    const actions: Action[] = [];
    const warmup = Math.max(0, Math.floor(start / (1440 * MINUTE)) * 1440 * MINUTE);
    const backfill = flag(params.backfill, "backfill", true);

    for (const ticker of symbols) {
      if (backfill) {
        await this.history.klines(ticker, "1m", warmup, end).catch(() => {});
        await this.history.marks(ticker, start, end).catch(() => {});
        await this.history.funding(ticker, start, end).catch(() => {});
      }
      const bars = readKlines(this.storage, ticker, "1m", start, end);
      if (!bars.length) throw new Fault(422, "HISTORY_MISSING", "No closed mainnet bars for " + ticker);
      const marks = this.storage.timeseries.query<Omit<Kline, "interval" | "closed" | "quoteVolume" | "v">, [string, number, number]>(
        "SELECT symbol,open_time AS openTime,close_time AS closeTime,open AS o,high AS h,low AS l,close AS c FROM mark_klines " +
        "WHERE symbol=? AND open_time>=? AND close_time<=? ORDER BY open_time",
      ).all(ticker, start, end);
      const byTime = new Map<number, Kline>(marks.map(mark => [mark.openTime, { ...mark, interval: "1m", closed: true, quoteVolume: 0, v: 0 }]));

      const metricsRows = this.storage.timeseries.query<MarkPrice & { bid: number | null; ask: number | null }, [number, string, number, number]>(
        "SELECT symbol,mark_price AS markPrice,index_price AS indexPrice,funding_rate AS fundingRate," +
        "next_funding_time AS nextFundingTime,ts+? AS eventTs,bid,ask FROM market_metrics WHERE symbol=? AND ts BETWEEN ? AND ?",
      ).all(MINUTE - 1, ticker, Math.max(0, start - MINUTE + 1), end - MINUTE + 1);
      const bookByMinute = new Map<number, { bid: number | null; ask: number | null }>();
      for (const m of metricsRows) {
        bookByMinute.set(m.eventTs - (MINUTE - 1), { bid: m.bid, ask: m.ask });
        const { bid: _b, ask: _a, ...markPayload } = m;
        actions.push({ ts: m.eventTs, archived: { topic: "market.mark_price", payload: { ...markPayload } } });
      }

      for (const bar of bars) {
        const quoted = bookByMinute.get(bar.openTime);
        actions.push({ ts: bar.closeTime, bar, mark: byTime.get(bar.openTime), bid: quoted?.bid, ask: quoted?.ask });
      }
      for (const funding of readFunding(this.storage, ticker, start, end, 10_000)) {
        actions.push({ ts: funding.fundingTime, funding });
      }
      const liquidations = this.storage.timeseries.query<{ tradeTime: number; [key: string]: unknown }, [string, number, number]>(
        "SELECT symbol,side,order_type AS orderType,price,avg_price AS avgPrice,qty,filled_qty AS filledQty,trade_time AS tradeTime " +
        "FROM liquidations WHERE symbol=? AND trade_time BETWEEN ? AND ? ORDER BY trade_time,seq LIMIT 100001",
      ).all(ticker, start, end);
      if (liquidations.length > 100_000) bad("Historical liquidation replay exceeds 100,000 records for " + ticker);
      for (const event of liquidations) actions.push({ ts: event.tradeTime, archived: { topic: "market.liquidation", payload: event } });
    }

    const order = (action: Action) => "funding" in action ? 0 : 1;
    actions.sort((a, b) => a.ts - b.ts || order(a) - order(b));

    const runId = randomUUID();
    const replay = new InProcessReplay({
      runId,
      start,
      symbols,
      settings,
      spreadBps,
      actions,
      storage: this.storage,
      history: this.history,
    });
    const limitSec = integer(input.timeoutSec ?? 300, "timeoutSec", 1, 900);
    const tempDir = await mkdtemp(join(tmpdir(), "quant-bt-"));

    try {
      const modulePath = await this.compileInProcess(resolved.source, runId, tempDir);
      registerInProcessRuntime(runId, replay.createBackend());
      const timer = setTimeout(() => {
        replay.close(new Fault(422, "BACKTEST_TIMEOUT", "In-process replay deadline expired"));
      }, limitSec * 1000);
      try {
        await import(modulePath);
        await replay.finishHandover();
      } finally {
        clearTimeout(timer);
      }

      if (replay.failure) throw replay.failure;
      if (!replay.finished) {
        throw new Fault(422, "BACKTEST_INCOMPLETE", "Strategy exited before completing the historical replay", replay.metrics());
      }
      const metrics = replay.metrics();
      this.storage.ledger.query("INSERT INTO backtest_runs VALUES (?,?,?,?,?,?,?,?)")
        .run(runId, resolved.target, resolved.codeHash, start, end, JSON.stringify({ ...settings, symbols, symbolRules: undefined }), JSON.stringify(metrics), Date.now());
      return {
        runId,
        target: resolved.target,
        codeHash: resolved.codeHash,
        start,
        end,
        symbols,
        completed: replay.completed,
        completionSummary: replay.summary,
        metrics,
      };
    } finally {
      replay.close();
      unregisterInProcessRuntime(runId);
      await rm(tempDir, { recursive: true, force: true });
    }
  }
}
