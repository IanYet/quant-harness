import { QuantError, UdsTransport } from "./transport-uds";
import type { Params } from "./transport-uds";
import { LocalTransport } from "./transport-local";
import { localDataDirectory } from "./paths";
import { createSdkSurface } from "./runtime-registry";
import type { SdkRuntimeBackend } from "./runtime-registry";
import type {
  AccountFullState, AccountSnapshot, AccountWatchEvent, AgentTaskStatus, AlgoOrderEvent,
  CheckpointEnvelope, CompletionOptions, FundingRate, Kline, Liquidation, MarketEvent, NormalizedT3ModelSelection,
  NotifyRequest, OpenOrder, OrderIntentStatus, OrderParams, OrderRef, StopHandler, TaskRequest,
  TradeAction, TradeFillEvent, WatcherCapabilities,
} from "./types";

export type * from "./types";
export { QuantError };

type Mode = "live" | "shadow" | "watcher" | "backtest" | "local";
type RunKind = "strategy" | "plan" | "watcher" | "backtest" | "local";

const token = process.env.QUANT_TOKEN;
const mode = (token ? (process.env.QUANT_MODE ?? "watcher") : "local") as Mode;
const runKind = (token ? (process.env.QUANT_RUN_KIND ?? (mode === "watcher" ? "watcher" : "strategy")) : "local") as RunKind;
const dir = mode === "local" ? localDataDirectory() : "/var/lib/quant-harness";
const sockets = {
  runtime: process.env.QUANT_SOCKET ?? dir + "/run/runtime.sock",
  storage: process.env.QUANT_STORAGE_SOCKET ?? dir + "/run/storage.sock",
};
const transport = mode === "local" ? new LocalTransport(sockets) : new UdsTransport(sockets, token);

let ready = Promise.resolve();
let handoverCb: (() => void | Promise<void>) | undefined;
let stopCb: StopHandler | undefined;
let activeHandover: string | undefined;

const rt = async <T>(path: string, args?: Params) => {
  await ready;
  return transport.request<T>("runtime", "/v1/" + path, args);
};
const write = async <T>(path: string, body?: unknown, method = "POST") => {
  await ready;
  return transport.request<T>("runtime", "/v1/" + path, undefined, method, body);
};
const history = <T>(path: string, args?: Params) => transport.request<T>("storage", "/v1/" + path, args);

async function* stream<T>(topics: string[], args: Params = {}) {
  await ready;
  yield* transport.stream<T>("/v1/stream", { ...args, topics: topics.join(",") });
}

type Handover = { handoverId: string; action: "stop" | "replace" | "shutdown"; orders: OpenOrder[] };
let finishing: Promise<void> | undefined;

async function finish(request: Handover | null) {
  if (!request || finishing) return finishing;
  activeHandover = request.handoverId;
  finishing = (async () => {
    const deadline = setTimeout(() => process.exit(1), 2900);
    try {
      const decision = request.action === "stop" && stopCb ? await stopCb(request) : await handoverCb?.();
      await write("handover/complete", { handoverId: request.handoverId, decision });
    } catch (error) {
      console.error("Handover callback failed", error);
      process.exit(1);
    } finally {
      clearTimeout(deadline);
    }
    process.exit(0);
  })();
  return finishing;
}

const ownGroup = () => (mode === "shadow" ? "shadow" : "trade");

const udsBackend: SdkRuntimeBackend = {
  mode,
  runKind,
  runId: process.env.QUANT_RUN_ID ?? "local",
  accountId: process.env.QUANT_ACCOUNT,
  epoch: process.env.QUANT_EPOCH === undefined ? undefined : Number(process.env.QUANT_EPOCH),
  capabilities: process.env.QUANT_CAPABILITIES ? JSON.parse(process.env.QUANT_CAPABILITIES) as WatcherCapabilities : undefined,
  now: () => Date.now(),
  marketSnapshot: (symbol, env) => rt("market/snapshot", { symbol, env }),
  marketWatch: (topics, opts) => stream<MarketEvent>(topics, { symbols: opts.symbols, intervals: opts.intervals, after_seq: opts.afterSeq }),
  marketKlines: (interval, opts) => history<Kline[]>("market/klines", { ...opts, interval }),
  marketFundingRates: opts => history<FundingRate[]>("market/funding-rates", opts),
  marketLiquidations: opts => history<Liquidation[]>("market/liquidations", opts),
  marketRest: <T>(path: string, args?: Record<string, unknown>) => rt<T>("market/rest/" + path, args),
  accountsList: () => rt("accounts"),
  accountsState: accountId => rt<AccountFullState>("accounts/" + encodeURIComponent(accountId) + "/state"),
  accountsFills: (accountId, opts) => rt<TradeFillEvent[]>("accounts/" + encodeURIComponent(accountId) + "/fills", {
    after_seq: opts?.afterSeq, through_seq: opts?.throughSeq, symbol: opts?.symbol,
  }),
  accountsWatch: (ids, topics, opts) => stream<AccountWatchEvent>(topics.map(topic => "trade." + topic), { accounts: ids, after_seq: opts?.afterSeq }),
  tradeOrder: (action: TradeAction, params: OrderParams) => write<OrderIntentStatus>("trade/order", { action, params }),
  tradeCancel: (ref: OrderRef) => write<OpenOrder>("trade/order", ref, "DELETE"),
  tradeCancelAll: opts => write("trade/orders", opts, "DELETE"),
  tradePositions: symbol => rt("trade/positions", { symbol }),
  tradeAccount: () => rt<AccountSnapshot>("trade/account"),
  tradeSetLeverage: (leverage, symbol) => write("trade/leverage", { leverage, symbol }),
  tradeGetOrder: (clientOrderId, symbol) => rt<OrderIntentStatus>("trade/order", { clientOrderId, symbol }),
  tradeOpenOrders: opts => rt<OpenOrder[]>("trade/open-orders", opts),
  tradeWatchFills: opts => stream<TradeFillEvent>([ownGroup() + ".fill"], { after_seq: opts?.afterSeq, symbols: opts?.symbol }),
  tradeWatchAlgoOrders: opts => stream<AlgoOrderEvent>([ownGroup() + ".algo_order"], { after_seq: opts?.afterSeq, symbols: opts?.symbol }),
  notifySend: (req: NotifyRequest) => write<{ queued: true; seq?: number }>("notify", req),
  agentsStartTask: (req: TaskRequest) => write<{ taskId: string; status?: string; deduplicated?: boolean; profile?: string; modelSelection?: NormalizedT3ModelSelection }>("agents/tasks", req),
  agentsGetTask: (taskId: string) => rt<AgentTaskStatus>("agents/tasks/" + encodeURIComponent(taskId)),
  stateLoad: <T = Record<string, unknown>>() => rt<CheckpointEnvelope<T> | null>("state"),
  stateSave: <T = Record<string, unknown>>(value: T, opts?: { schemaVersion?: number }) =>
    write<CheckpointEnvelope<T>>("state", { data: value, schemaVersion: opts?.schemaVersion, handoverId: activeHandover }, "PUT"),
  onHandover(cb) { handoverCb = cb; },
  onStop(cb) { stopCb = cb; },
  async complete(summary?: string | Record<string, unknown>, opts?: CompletionOptions) {
    if (finishing) return finishing;
    finishing = (async () => {
      await write("run/complete", {
        summary: summary === undefined ? undefined : (typeof summary === "string" ? { message: summary } : summary),
        notify: opts?.notify,
        level: opts?.level,
        title: opts?.title,
      });
      process.exit(0);
    })();
    return finishing;
  },
};

export const { market, accounts, trade, notify, agents, state, harness } = createSdkSurface(udsBackend);

if (token && mode !== "backtest") {
  const handshake = Promise.withResolvers<number>();
  ready = handshake.promise.then(() => {});
  let lastHealthy = Date.now();

  process.on("SIGTERM", () => {
    if (finishing) return;
    void transport.request<Handover | null>("runtime", "/v1/handover").then(value => {
      if (!value) process.exit(0);
      handshake.resolve(0);
      return finish(value);
    }).catch(() => process.exit(1));
  });

  const check = async () => {
    try {
      const res = await transport.request<{ ready: boolean; watermark?: number }>(
        "runtime", "/v1/session/ready", undefined, "POST", undefined, AbortSignal.timeout(2000),
      );
      lastHealthy = Date.now();
      handshake.resolve(res.watermark ?? 0);
    } catch {
      if (Date.now() - lastHealthy >= 60_000) process.exit(1);
    }
  };
  void check();
  setInterval(() => void check(), 3000).unref();

  void (async () => {
    try {
      const startSeq = await handshake.promise;
      // Check pending handover once before subscribing from current watermark (avoids full table scan from seq=0).
      const pending = await transport.request<Handover | null>("runtime", "/v1/handover").catch(() => null);
      if (pending) {
        await finish(pending);
        return;
      }
      for await (const event of transport.stream<{ payload: Handover }>("/v1/stream", {
        topics: "sys.handover",
        after_seq: startSeq,
      })) {
        await finish(event.payload);
      }
    } catch (error) {
      if (!finishing) console.error("Lifecycle stream ended", error);
    }
  })();
}
