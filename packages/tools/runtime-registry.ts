import { QuantError } from "./transport-uds";
import type {
  AccountFullState, AccountSnapshot, AccountTopic, AccountWatchEvent, AgentTaskStatus, AlgoOrderEvent,
  BookTicker, CheckpointEnvelope, CompletionOptions, ExchangeSymbolInfo, FundingInfo, FundingRate, FuturesPeriod,
  Kline, KlineInterval, Liquidation, LongShortRatioPoint, MarketEvent, MarketSnapshot, MarketTopic,
  NormalizedT3ModelSelection, NotifyRequest, OpenInterestPoint, OpenInterestSnapshot, OpenOrder, OrderBookSnapshot,
  OrderIntentStatus, OrderParams, OrderRef, PositionLeg, Positions, PremiumIndexSnapshot, StopHandler,
  TakerVolumePoint, TaskRequest, Ticker24h, TradeAction, TradeFillEvent, WatcherCapabilities,
} from "./types";

type TimeRange = { symbol?: string; start?: number; end?: number; limit?: number };
type PeriodParams = TimeRange & { period?: FuturesPeriod };
type FillRange = { afterSeq?: number; throughSeq?: number; symbol?: string };

export interface SdkRuntimeBackend {
  readonly mode: "live" | "shadow" | "watcher" | "backtest" | "local";
  readonly runKind: "strategy" | "plan" | "watcher" | "backtest" | "local";
  readonly runId: string;
  readonly accountId?: string;
  readonly epoch?: number;
  readonly capabilities?: WatcherCapabilities;
  now(): number;
  marketSnapshot(symbol?: string, env?: "mainnet" | "testnet"): Promise<unknown>;
  marketWatch(topics: string[], opts: { symbols?: string[]; intervals?: KlineInterval[]; afterSeq?: number }): AsyncGenerator<MarketEvent>;
  marketKlines(interval: KlineInterval, opts: TimeRange & { start: number; end: number; backfill?: boolean }): Promise<Kline[]>;
  marketFundingRates(opts?: TimeRange & { backfill?: boolean }): Promise<FundingRate[]>;
  marketLiquidations(opts?: TimeRange): Promise<Liquidation[]>;
  marketRest<T>(path: string, args?: Record<string, unknown>): Promise<T>;
  accountsList(): Promise<Array<{ accountId: string; mode: "live" | "shadow"; allowedSymbols: string[] }>>;
  accountsState(accountId: string): Promise<AccountFullState>;
  accountsFills(accountId: string, opts?: FillRange): Promise<TradeFillEvent[]>;
  accountsWatch(ids: string[] | "*", topics: AccountTopic[], opts?: { afterSeq?: number }): AsyncGenerator<AccountWatchEvent>;
  tradeOrder(action: TradeAction, params: OrderParams): Promise<OrderIntentStatus>;
  tradeCancel(ref: OrderRef): Promise<OpenOrder>;
  tradeCancelAll(opts?: { symbol?: string; includeConditional?: boolean }): Promise<{ canceledStandard: number; canceledConditional: number }>;
  tradePositions(symbol?: string): Promise<unknown>;
  tradeAccount(): Promise<AccountSnapshot>;
  tradeSetLeverage(leverage: number, symbol?: string): Promise<{ symbol: string; leverage: number }>;
  tradeGetOrder(clientOrderId: string, symbol?: string): Promise<OrderIntentStatus>;
  tradeOpenOrders(opts?: { symbol?: string; includeConditional?: boolean }): Promise<OpenOrder[]>;
  tradeWatchFills(opts?: { afterSeq?: number; symbol?: string }): AsyncGenerator<TradeFillEvent>;
  tradeWatchAlgoOrders(opts?: { afterSeq?: number; symbol?: string }): AsyncGenerator<AlgoOrderEvent>;
  notifySend(req: NotifyRequest): Promise<{ queued: true; seq?: number }>;
  agentsStartTask(req: TaskRequest): Promise<{ taskId: string; status?: string; deduplicated?: boolean; profile?: string; modelSelection?: NormalizedT3ModelSelection }>;
  agentsGetTask(taskId: string): Promise<AgentTaskStatus>;
  stateLoad<T = Record<string, unknown>>(): Promise<CheckpointEnvelope<T> | null>;
  stateSave<T = Record<string, unknown>>(value: T, opts?: { schemaVersion?: number }): Promise<CheckpointEnvelope<T>>;
  onHandover(cb: () => void | Promise<void>): void;
  onStop(cb: StopHandler): void;
  complete(summary?: string | Record<string, unknown>, opts?: CompletionOptions): Promise<void>;
}

export function createSdkSurface(backend: SdkRuntimeBackend) {
  const rest = <T>(path: string, args?: Record<string, unknown>) => backend.marketRest<T>(path, args);
  const market = {
    snapshot<S extends string>(symbol?: S, opts?: { environment?: "mainnet" | "testnet" }) {
      return backend.marketSnapshot(symbol, opts?.environment) as Promise<S extends "*" ? Record<string, MarketSnapshot> : MarketSnapshot>;
    },
    watch(topics: MarketTopic[], opts: { symbols?: string[]; intervals?: KlineInterval[]; afterSeq?: number } = {}) {
      return backend.marketWatch(topics.map(topic => "market." + topic), opts);
    },
    klines(interval: KlineInterval, opts: TimeRange & { start: number; end: number; backfill?: boolean }) {
      return backend.marketKlines(interval, opts);
    },
    fundingRates(opts?: TimeRange & { backfill?: boolean }) { return backend.marketFundingRates(opts); },
    liquidations(opts?: TimeRange) { return backend.marketLiquidations(opts); },
    exchangeInfo(symbol?: string) { return rest<ExchangeSymbolInfo[]>("exchange-info", { symbol }); },
    depth(opts?: { symbol?: string; limit?: 5 | 10 | 20 | 50 | 100 | 500 | 1000 }) { return rest<OrderBookSnapshot>("depth", opts); },
    restKlines(opts: TimeRange & { interval: KlineInterval }) { return rest<Kline[]>("klines", opts); },
    markPriceKlines(opts: TimeRange & { interval: KlineInterval }) { return rest<Kline[]>("mark-klines", opts); },
    ticker24h(symbol?: string) { return rest<Ticker24h | Ticker24h[]>("ticker-24h", { symbol }); },
    bookTicker(symbol?: string) { return rest<BookTicker | BookTicker[]>("book-ticker", { symbol }); },
    premiumIndex(symbol?: string) { return rest<PremiumIndexSnapshot | PremiumIndexSnapshot[]>("premium-index", { symbol }); },
    fundingInfo(symbol?: string) { return rest<FundingInfo[]>("funding-info", { symbol }); },
    openInterest(symbol?: string) { return rest<OpenInterestSnapshot>("open-interest", { symbol }); },
    openInterestHist(opts?: PeriodParams) { return rest<OpenInterestPoint[]>("open-interest-hist", opts); },
    longShortRatio(kind: "top_accounts" | "top_positions" | "global_accounts", opts?: PeriodParams) {
      const paths = { top_accounts: "top-ls-accounts", top_positions: "top-ls-positions", global_accounts: "global-ls-accounts" };
      return rest<LongShortRatioPoint[]>(paths[kind], opts);
    },
    takerVolume(opts?: PeriodParams) { return rest<TakerVolumePoint[]>("taker-volume", opts); },
  };

  const accounts = {
    list: () => backend.accountsList(),
    state: (accountId: string) => backend.accountsState(accountId),
    fills: (accountId: string, opts?: FillRange) => backend.accountsFills(accountId, opts),
    watch: (ids: string[] | "*", topics: AccountTopic[], opts?: { afterSeq?: number }) => backend.accountsWatch(ids, topics, opts),
  };

  const trade = {
    openLong: (params: OrderParams) => backend.tradeOrder("openLong", params),
    closeLong: (params: OrderParams) => backend.tradeOrder("closeLong", params),
    openShort: (params: OrderParams) => backend.tradeOrder("openShort", params),
    closeShort: (params: OrderParams) => backend.tradeOrder("closeShort", params),
    cancel: (ref: OrderRef) => backend.tradeCancel(ref),
    cancelAll: (opts?: { symbol?: string; includeConditional?: boolean }) => backend.tradeCancelAll(opts),
    positions: (symbol?: string) => backend.tradePositions(symbol) as Promise<{ long: PositionLeg; short: PositionLeg }>,
    allPositions: () => backend.tradePositions("*") as Promise<Positions>,
    account: () => backend.tradeAccount(),
    setLeverage: (leverage: number, symbol?: string) => backend.tradeSetLeverage(leverage, symbol),
    getOrder: (clientOrderId: string, symbol?: string) => backend.tradeGetOrder(clientOrderId, symbol),
    openOrders: (opts?: { symbol?: string; includeConditional?: boolean }) => backend.tradeOpenOrders(opts),
    watchFills: (opts?: { afterSeq?: number; symbol?: string }) => backend.tradeWatchFills(opts),
    watchAlgoOrders: (opts?: { afterSeq?: number; symbol?: string }) => backend.tradeWatchAlgoOrders(opts),
  };

  const notify = { send: (req: NotifyRequest) => backend.notifySend(req) };
  const agents = {
    startTask: (req: TaskRequest) => backend.agentsStartTask(req),
    getTask: (taskId: string) => backend.agentsGetTask(taskId),
  };
  const state = {
    load: <T = Record<string, unknown>>() => backend.stateLoad<T>(),
    save: <T = Record<string, unknown>>(value: T, opts?: { schemaVersion?: number }) => backend.stateSave<T>(value, opts),
  };
  const harness = {
    get mode() { return backend.mode; },
    get runKind() { return backend.runKind; },
    get runId() { return backend.runId; },
    get accountId() { return backend.accountId; },
    get epoch() { return backend.epoch; },
    get capabilities() { return backend.capabilities; },
    now: () => backend.now(),
    onHandover: (cb: () => void | Promise<void>) => backend.onHandover(cb),
    onStop: (cb: StopHandler) => backend.onStop(cb),
    complete: (summary?: string | Record<string, unknown>, opts?: CompletionOptions) => backend.complete(summary, opts),
  };

  return { market, accounts, trade, notify, agents, state, harness, QuantError };
}

const REGISTRY_KEY = Symbol.for("quant.harness.inprocess.runtimes");
const runtimes: Map<string, SdkRuntimeBackend> =
  ((globalThis as Record<symbol, Map<string, SdkRuntimeBackend> | undefined>)[REGISTRY_KEY] ??= new Map());

export function registerInProcessRuntime(runId: string, backend: SdkRuntimeBackend) {
  runtimes.set(runId, backend);
}

export function unregisterInProcessRuntime(runId: string) {
  runtimes.delete(runId);
}

export function bindInProcessRuntime(runId: string) {
  const backend = runtimes.get(runId);
  if (!backend) throw new QuantError("UNAVAILABLE", "In-process backtest runtime is not active for " + runId);
  return createSdkSurface(backend);
}
