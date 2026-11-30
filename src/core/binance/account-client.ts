import type { AccountFullState, OpenOrder, PositionLeg, Positions } from "@quant/tools";
import type { AccountConfig, AccountMode, BinanceConfig } from "../../shared/config";
import { Fault } from "../../shared/http";
import { canonical, sha256 } from "../../shared/fs";
import { legs } from "../gateway";
import type { ExchangeAccount } from "../gateway";
import { orderTopic, Orders } from "../orders";
import type { Emit } from "../event-bus";
import { isClosing, isOrderClosing, isPerpetualContract } from "../risk";
import type { NormalizedOrder } from "../risk";
import { PublicMarket } from "./public-ws";
import { BinanceError, BinanceRest, exchangeJson, WeightBucket } from "./signer";

type Row = Record<string, unknown>;
type Snapshot = Omit<AccountFullState, "openOrders" | "reconciling">;
type BunWebSocket = WebSocket & { ping?: () => void; terminate?: () => void };

const DAY = 86_400_000;
const terminal = new Set(["FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH", "FINISHED"]);
const keyFor = (order: OpenOrder) => order.symbol + ":" + (order.kind === "STANDARD" ? "order:" + order.exchangeOrderId : "algo:" + order.algoId);
const n = (value: unknown) => Number(value ?? 0);
const optional = (value: unknown) => value === undefined || value === null || value === "" ? undefined : Number(value);
const id = (value: unknown) => value === undefined || value === null || value === "" || value === 0 || value === "0" ? undefined : String(value);
const STABLE_QUOTE_ASSETS = new Set(["USDT", "USDC", "BUSD", "FDUSD", "BFUSD", "USDP"]);

function decodeOrder(row: Row, kind: OpenOrder["kind"], clock = Date.now()): OpenOrder {
  const standard = kind === "STANDARD";
  const current = row.updateTime ?? row.T ?? row.time ?? clock;
  const clientAlgoId = id(row.clientAlgoId ?? row.caid);
  const status = String(row.algoStatus ?? row.status ?? row.X ?? "NEW");
  const closePosition = row.closePosition === true || row.closePosition === "true" || row.cp === true ? true : undefined;
  const reduceOnly = row.reduceOnly === true || row.reduceOnly === "true" || row.R === true ? true : undefined;
  return {
    kind,
    symbol: String(row.symbol ?? row.s),
    orderType: String(row.orderType ?? row.type ?? row.o) as OpenOrder["orderType"],
    side: String(row.side ?? row.S) as OpenOrder["side"],
    positionSide: String(row.positionSide ?? row.ps) as OpenOrder["positionSide"],
    status,
    source: "external",
    qty: n(row.origQty ?? row.quantity ?? row.q),
    closePosition,
    reduceOnly,
    price: optional(row.price ?? row.p),
    triggerPrice: optional(row.triggerPrice ?? row.tp),
    filledQty: n(row.executedQty ?? row.z),
    exchangeOrderId: standard ? id(row.orderId ?? row.i) : undefined,
    algoId: standard ? undefined : id(row.algoId ?? row.aid),
    actualOrderId: standard ? undefined : id(row.actualOrderId ?? row.ai),
    exchangeClientId: standard ? id(row.clientOrderId ?? row.c) : clientAlgoId,
    clientAlgoId,
    createdAt: n(row.createTime ?? row.time ?? current),
    updatedAt: n(current),
  };
}

export class BinanceAccount implements ExchangeAccount {
  readonly client: BinanceRest;
  readonly env: "mainnet" | "testnet";
  private readonly wsBase: string;
  private socket?: BunWebSocket;
  private state: Snapshot;
  private balances: Record<string, { walletBalance: number; crossWalletBalance: number }> = Object.create(null);
  private positionTimes = new Map<string, number>();
  private ordersCache = new Map<string, OpenOrder>();
  private privateWsAt = 0;
  private balanceAt = 0;
  private streamReady = false;
  private configured = false;
  private hedge = false;
  private oneWayExposure = false;
  private shadowed?: Row[];
  private refreshing?: Promise<void>;
  private accountSyncTimer?: ReturnType<typeof setTimeout>;
  private tuning = new Set<string>();
  private error?: string;
  private readonly abort = new AbortController();

  constructor(
    readonly mode: AccountMode,
    readonly id: string,
    public config: AccountConfig,
    endpoints: BinanceConfig,
    keys: { apiKey: string; apiSecret: string },
    bucket: WeightBucket,
    private readonly market: PublicMarket,
    private readonly orders: Orders,
  ) {
    this.env = mode === "live" ? "mainnet" : "testnet";
    this.client = new BinanceRest(mode === "live" ? endpoints.mainnetRest : endpoints.testnetRest, bucket, keys);
    this.wsBase = mode === "live" ? endpoints.mainnetWs : endpoints.testnetWs;
    this.state = { accountId: id, mode, walletBalance: 0, availableBalance: 0, unrealizedPnl: 0, positions: {}, leverages: {}, balances: {} };
    this.tuning = new Set(config.allowedSymbols);
  }

  private get db() { return this.orders.bus.db; }

  private signed<T>(
    path: string,
    params: Record<string, string | number | boolean | undefined> = {},
    method = "GET",
    weight = 1,
    priority = false,
    uncertainWrite = false,
  ) {
    return this.client.request<T>("/fapi/" + path, params, { method, signed: true, weight, priority, uncertainWrite, signal: this.abort.signal });
  }

  rules(symbol: string, priority = false) {
    if (!priority && this.tuning.has(symbol)) throw new Fault(503, "RECONCILING", "New symbol configuration is not verified");
    return this.market.restProxy.rules(symbol, this.env, priority);
  }

  mark(symbol: string) { return this.market.mark(symbol, this.env); }

  private modeCompatible() {
    if (this.config.positionMode === "hedge") return this.hedge;
    if (this.config.positionMode === "oneway") return !this.hedge;
    return true;
  }

  healthy() {
    return { ready: this.streamReady && this.configured && this.modeCompatible(), privateWsAt: this.privateWsAt, error: this.error };
  }

  view(): AccountFullState {
    return {
      ...this.state,
      balances: { ...this.balances },
      positions: { ...this.state.positions },
      leverages: { ...this.state.leverages },
      openOrders: [...this.ordersCache.values()].filter(order => !terminal.has(order.status))
        .map(order => this.orders.annotate(this.orders.identify(this, order), order)),
      reconciling: !this.healthy().ready,
    };
  }

  private info(topic: string, payload: Record<string, unknown>, emit: Emit, ts = Date.now()) {
    return emit(orderTopic(this.mode, topic), "account:" + this.id, structuredClone({ ...payload, accountId: this.id, mode: this.mode }), ts);
  }

  private acceptKeys(key: string, ts: number) {
    return this.db.query("INSERT INTO private_event_keys VALUES (?,?) ON CONFLICT DO NOTHING")
      .run(this.mode + ":" + this.id + ":" + key, ts).changes > 0;
  }

  private recordOrder(order: OpenOrder, raw: Row) {
    const key = keyFor(order);
    if (key.endsWith(":undefined")) throw new Error("Binance order has no ID");
    const previous = this.ordersCache.get(key);
    const future = this.orders.bus.commit(emit => this.persistOrder(order, raw, emit));
    if (!previous || (order.updatedAt >= previous.updatedAt && (!terminal.has(previous.status) || terminal.has(order.status)))) {
      this.ordersCache.set(key, future);
      if (this.ordersCache.size > 2500) {
        for (const [id, old] of this.ordersCache) {
          if (terminal.has(old.status)) this.ordersCache.delete(id);
          if (this.ordersCache.size < 2000) break;
        }
      }
    }
    return future;
  }

  private persistOrder(order: OpenOrder, raw: Row, emit: Emit, historical = false) {
    const key = keyFor(order);
    if (key.endsWith(":undefined")) throw new Error("Binance order has no ID");
    const tagged = this.orders.updateFromExchange(this, order);
    const owner = tagged.runId ?? tagged.source;
    const eventKey = ["order", key, order.updatedAt, order.status, order.filledQty, order.actualOrderId, owner].join(":");
    if (this.acceptKeys(eventKey, order.updatedAt)) {
      this.info(order.kind === "STANDARD" ? "order" : "algo_order", {
        ...tagged,
        ...(historical ? { historical: true } : {}),
        avgPrice: optional(raw.avgPrice ?? raw.ap),
        callbackRate: optional(raw.callbackRate ?? raw.cr),
        workingType: raw.workingType ?? raw.wt,
      }, emit, order.updatedAt);
    }
    return tagged;
  }

  private persistFill(row: Row, ts: number, emit: Emit, historical = false) {
    const symbol = String(row.symbol ?? row.s);
    const tradeId = id(row.id ?? row.t);
    const exchangeOrderId = id(row.orderId ?? row.i);
    const rawClientId = id(row.c);
    const qty = n(row.qty ?? row.l);
    if (!tradeId || !exchangeOrderId || !(qty > 0)) return;
    const intent = this.orders.identify(this, { symbol, exchangeOrderId, exchangeClientId: rawClientId });
    const payload = {
      symbol,
      tradeId,
      exchangeOrderId,
      exchangeClientId: rawClientId,
      qty,
      ts,
      side: row.side ?? row.S,
      positionSide: row.positionSide ?? row.ps,
      source: intent?.source ?? "external",
      clientOrderId: intent?.client_order_id,
      runId: intent?.run_id ?? undefined,
      strategyId: intent?.strategy_id ?? undefined,
      price: n(row.price ?? row.L),
      fee: n(row.commission ?? row.n),
      feeAsset: row.commissionAsset ?? row.N ?? "USDT",
      realizedPnl: n(row.realizedPnl ?? row.rp),
      ...(historical ? { historical: true } : {}),
    };
    const key = ["fill", symbol, tradeId, intent?.exchange_client_id ?? "external"].join(":");
    if (this.acceptKeys(key, ts)) {
      const event = this.info("fill", payload, emit, ts);
      this.db.query(
        "INSERT INTO recent_fills(mode,account_id,symbol,trade_id,event_seq,payload_json,ts) VALUES (?,?,?,?,?,?,?) " +
        "ON CONFLICT(mode,account_id,symbol,trade_id) DO UPDATE SET event_seq=excluded.event_seq,payload_json=excluded.payload_json",
      ).run(this.mode, this.id, symbol, tradeId, event.seq, JSON.stringify(event.payload), ts);
    }
  }

  private activeOwnerAt(ts: number): { runId?: string; strategyId?: string } {
    const row = this.db.query<{ run_id: string; target_json: string }, [string, string, number, number]>(
      "SELECT run_id, target_json FROM active_runs WHERE mode=? AND account_id=? AND started_at<=? AND (ended_at IS NULL OR ended_at>=?) ORDER BY started_at DESC LIMIT 1",
    ).get(this.mode, this.id, ts, ts);
    if (!row) return {};
    const target = JSON.parse(row.target_json) as { strategyId?: string };
    return { runId: row.run_id, strategyId: target.strategyId };
  }

  private income(row: Row, emit: Emit) {
    const ts = n(row.time);
    const key = ["income", row.incomeType, row.tranId].join(":");
    if (!this.acceptKeys(key, ts)) return;
    const owner = this.activeOwnerAt(ts);
    this.info("income", {
      incomeType: row.incomeType,
      tranId: String(row.tranId),
      symbol: row.symbol || null,
      amount: row.income,
      asset: row.asset,
      runId: owner.runId ?? null,
      strategyId: owner.strategyId ?? null,
      ts,
    }, emit, ts);
  }

  private recomputeMarginAndLiquidation() {
    let totalWallet = 0;
    let totalCrossWallet = 0;
    for (const [asset, bal] of Object.entries(this.balances)) {
      if (STABLE_QUOTE_ASSETS.has(asset)) {
        totalWallet += bal.walletBalance;
        totalCrossWallet += bal.crossWalletBalance;
      }
    }
    if (totalWallet > 0 || Object.keys(this.balances).length > 0) {
      this.state.walletBalance = totalWallet;
    }

    let unrealizedPnl = 0;
    let positionInitialMargin = 0;
    let totalMaintenance = 0;
    const openLegs: PositionLeg[] = [];

    for (const [symbol, pair] of Object.entries(this.state.positions)) {
      const lev = Math.max(1, this.state.leverages[symbol] ?? pair.long.leverage ?? 1);
      for (const leg of [pair.long, pair.short]) {
        if (leg.qty <= 0) {
          leg.liquidationPrice = 0;
          leg.unrealizedPnl = 0;
          continue;
        }
        const mark = leg.markPrice || this.mark(symbol)?.price || leg.entryPrice;
        leg.markPrice = mark;
        unrealizedPnl += leg.unrealizedPnl;
        positionInitialMargin += (leg.qty * mark) / Math.max(1, leg.leverage || lev);
        totalMaintenance += leg.qty * mark * 0.005;
        openLegs.push(leg);
      }
    }

    let openOrderMargin = 0;
    for (const order of this.ordersCache.values()) {
      if (terminal.has(order.status) || order.kind !== "STANDARD" || isOrderClosing(order)) continue;
      const remaining = Math.max(0, order.qty - (order.filledQty ?? 0));
      const refPrice = order.price ?? this.mark(order.symbol)?.price ?? 0;
      const lev = Math.max(1, this.state.leverages[order.symbol] ?? 1);
      openOrderMargin += (remaining * refPrice) / lev;
    }

    this.state.unrealizedPnl = unrealizedPnl;
    const baseWallet = totalCrossWallet > 0 ? totalCrossWallet : this.state.walletBalance;
    this.state.availableBalance = Math.max(0, baseWallet + unrealizedPnl - positionInitialMargin - openOrderMargin);
    this.state.balances = { ...this.balances };

    // Estimate cross liquidation price immediately for newly opened legs lacking an exchange liquidationPrice.
    const equity = baseWallet + unrealizedPnl;
    for (const leg of openLegs) {
      if (leg.liquidationPrice > 0 || !(leg.entryPrice > 0)) continue;
      const mmr = 0.005;
      const buffer = Math.max(0, equity - totalMaintenance);
      if (leg.side === "LONG") {
        const est = leg.markPrice - buffer / (leg.qty * (1 + mmr));
        leg.liquidationPrice = Math.max(0, est);
      } else {
        const est = leg.markPrice + buffer / (leg.qty * (1 - mmr));
        leg.liquidationPrice = Math.max(0, est);
      }
    }
  }

  private scheduleAccountSync() {
    if (this.accountSyncTimer || this.abort.signal.aborted) return;
    this.accountSyncTimer = setTimeout(() => {
      this.accountSyncTimer = undefined;
      if (!this.streamReady || this.abort.signal.aborted) return;
      void this.syncAccountSnapshot().catch(() => {});
    }, 300);
    this.accountSyncTimer.unref?.();
  }

  /** Lightweight REST sync for exact exchange-computed availableBalance and liquidationPrice (runs outside serial lock). */
  private async syncAccountSnapshot() {
    const before = Date.now();
    const [account, positions] = await Promise.all([
      this.signed<Row>("v2/account", {}, "GET", 5),
      this.signed<Row[]>("v2/positionRisk", {}, "GET", 5),
    ]);
    if (!Array.isArray(positions)) return;
    const assets = Array.isArray(account.assets) ? account.assets as Row[] : [];
    for (const a of assets) {
      const name = String(a.asset ?? "");
      if (name) this.balances[name] = { walletBalance: n(a.walletBalance), crossWalletBalance: n(a.crossWalletBalance) };
    }
    for (const raw of positions) {
      const symbol = String(raw.symbol ?? raw.s ?? "");
      const amt = n(raw.positionAmt ?? raw.pa);
      const tracked = this.config.allowedSymbols.includes(symbol) || amt !== 0 || Boolean(this.state.positions[symbol]);
      if (!tracked) continue;
      if (Number(raw.leverage) > 0) this.state.leverages[symbol] = Number(raw.leverage);
      this.applyPosition(raw, before);
    }
    if (before >= this.balanceAt) {
      this.balanceAt = before;
      this.state.walletBalance = n(account.totalWalletBalance);
      this.state.availableBalance = n(account.availableBalance);
      this.state.unrealizedPnl = n(account.totalUnrealizedProfit);
      this.state.balances = { ...this.balances };
    }
  }

  /** Exposed for unit tests to feed synthetic private WS frames. */
  handlePrivateFrame(message: Row) {
    this.frame(message);
  }

  private frame(message: Row) {
    const ts = n(message.T ?? message.E ?? Date.now());
    if (message.e === "ORDER_TRADE_UPDATE") {
      const o = message.o as Row;
      this.recordOrder(decodeOrder(o, "STANDARD", ts), o);
      if (o.x === "TRADE" || Number(o.l) > 0) this.orders.bus.commit(emit => this.persistFill(o, n(o.T ?? ts), emit));
      return;
    }
    if (message.e === "ALGO_UPDATE") {
      const o = message.o as Row;
      this.recordOrder(decodeOrder(o, "CONDITIONAL", ts), o);
      return;
    }
    if (message.e !== "ACCOUNT_UPDATE") return;
    const update = message.a as { B?: Row[]; P?: Row[] };
    for (const value of update.P ?? []) this.applyPosition(value, ts);
    if (ts >= this.balanceAt) {
      this.balanceAt = ts;
      for (const bal of update.B ?? []) {
        const asset = String(bal.a ?? "");
        if (!asset) continue;
        this.balances[asset] = {
          walletBalance: n(bal.wb),
          crossWalletBalance: n(bal.cw ?? bal.wb),
        };
      }
    }
    this.recomputeMarginAndLiquidation();
    if (update.P?.length || update.B?.length) this.scheduleAccountSync();
    this.orders.bus.commit(emit => {
      if (!this.acceptKeys("account:" + sha256(canonical(message)), ts)) return;
      if (update.P?.length) this.info("position", { positions: this.state.positions }, emit, ts);
      this.info("account", { ...this.state }, emit, ts);
    }, 2);
  }

  private applyPosition(
    raw: Row,
    ts: number,
    positions: Positions = this.state.positions,
    times = this.positionTimes,
    leverages = this.state.leverages,
  ) {
    const symbol = String(raw.symbol ?? raw.s);
    const side = raw.positionSide ?? raw.ps;
    if (side === "BOTH") {
      const key = symbol + ":BOTH";
      const when = n(raw.updateTime ?? ts) || ts;
      if (when < (times.get(key) ?? 0)) return;
      const pair = legs(positions, symbol, leverages[symbol]);
      const signedAmt = n(raw.positionAmt ?? raw.pa);
      const lev = n(raw.leverage ?? leverages[symbol] ?? pair.long.leverage ?? pair.short.leverage);
      const mark = n(raw.markPrice ?? this.mark(symbol)?.price ?? pair.long.markPrice ?? pair.short.markPrice);
      const activeSide = signedAmt > 0 ? "LONG" : signedAmt < 0 ? "SHORT" : undefined;
      const qty = Math.abs(signedAmt);
      const oldActive = activeSide === "LONG" ? pair.long : activeSide === "SHORT" ? pair.short : undefined;
      const entryPrice = qty === 0 ? 0 : n(raw.entryPrice ?? raw.ep);
      const liqFromRaw = optional(raw.liquidationPrice);
      const liqPrice = qty === 0 ? 0 : (liqFromRaw !== undefined ? liqFromRaw : (oldActive && oldActive.qty === qty ? oldActive.liquidationPrice : 0));
      const unrealizedPnl = qty === 0 ? 0 : n(raw.unRealizedProfit ?? raw.up);
      pair.long = activeSide === "LONG"
        ? { symbol, side: "LONG", qty, leverage: lev, entryPrice, markPrice: mark, unrealizedPnl, liquidationPrice: liqPrice }
        : { symbol, side: "LONG", qty: 0, leverage: lev, entryPrice: 0, markPrice: mark, unrealizedPnl: 0, liquidationPrice: 0 };
      pair.short = activeSide === "SHORT"
        ? { symbol, side: "SHORT", qty, leverage: lev, entryPrice, markPrice: mark, unrealizedPnl, liquidationPrice: liqPrice }
        : { symbol, side: "SHORT", qty: 0, leverage: lev, entryPrice: 0, markPrice: mark, unrealizedPnl: 0, liquidationPrice: 0 };
      positions[symbol] = pair;
      times.set(key, when);
      return;
    }
    if (side !== "LONG" && side !== "SHORT") return;
    const key = symbol + ":" + side;
    const when = n(raw.updateTime ?? ts) || ts;
    if (when < (times.get(key) ?? 0)) return;
    const pair = legs(positions, symbol, leverages[symbol]);
    const old = pair[side === "LONG" ? "long" : "short"];
    const qty = Math.abs(n(raw.positionAmt ?? raw.pa));
    const entryPrice = qty === 0 ? 0 : n(raw.entryPrice ?? raw.ep);
    const liqFromRaw = optional(raw.liquidationPrice);
    const liqPrice = qty === 0 ? 0 : (liqFromRaw !== undefined ? liqFromRaw : (old.qty !== qty ? 0 : old.liquidationPrice));
    const position: PositionLeg = {
      symbol,
      side,
      qty,
      leverage: n(raw.leverage ?? leverages[symbol] ?? old.leverage),
      entryPrice,
      markPrice: n(raw.markPrice ?? this.mark(symbol)?.price ?? old.markPrice),
      unrealizedPnl: qty === 0 ? 0 : n(raw.unRealizedProfit ?? raw.up),
      liquidationPrice: liqPrice,
    };
    pair[side === "LONG" ? "long" : "short"] = position;
    positions[symbol] = pair;
    times.set(key, when);
  }

  refresh() {
    if (!this.refreshing) this.refreshing = this.fetchState().finally(() => { this.refreshing = undefined; });
    return this.refreshing;
  }

  private async fetchState() {
    const before = Date.now();
    const pending: Row[] = [];
    const wasBuffering = this.shadowed;
    if (!wasBuffering) this.shadowed = pending;
    try {
      const [account, positions, open, algos] = await Promise.all([
        this.signed<Row>("v2/account", {}, "GET", 5),
        this.signed<Row[]>("v2/positionRisk", {}, "GET", 5),
        this.signed<Row[]>("v1/openOrders", {}, "GET", 40),
        this.signed<Row[]>("v1/openAlgoOrders", {}, "GET", 40),
      ]);
      if (!Array.isArray(positions) || !Array.isArray(open) || !Array.isArray(algos)) throw new Error("Incomplete exchange snapshot");
      const assets = Array.isArray(account.assets) ? account.assets as Row[] : [];
      const nextBalances: Record<string, { walletBalance: number; crossWalletBalance: number }> = Object.create(null);
      for (const a of assets) {
        const name = String(a.asset ?? "");
        if (name) nextBalances[name] = { walletBalance: n(a.walletBalance), crossWalletBalance: n(a.crossWalletBalance) };
      }
      this.balances = nextBalances;
      const openSymbols = new Set<string>();
      for (const row of [...algos, ...open]) {
        const s = String(row.symbol ?? row.s ?? "");
        if (s) openSymbols.add(s);
      }
      const leverages: Record<string, number> = Object.create(null);
      const allPositions: Positions = Object.create(null);
      this.positionTimes = new Map();
      this.oneWayExposure = positions.some(raw => raw.positionSide === "BOTH" && n(raw.positionAmt) !== 0);
      for (const raw of positions) {
        const symbol = String(raw.symbol ?? raw.s ?? "");
        const amt = n(raw.positionAmt ?? raw.pa);
        const tracked = this.config.allowedSymbols.includes(symbol) || amt !== 0 || openSymbols.has(symbol);
        if (!tracked) continue;
        if (Number(raw.leverage) > 0) leverages[symbol] = Number(raw.leverage);
        this.applyPosition(raw, before, allPositions, this.positionTimes, leverages);
      }
      this.state = {
        ...this.state,
        positions: allPositions,
        leverages,
        balances: { ...this.balances },
        walletBalance: n(account.totalWalletBalance),
        availableBalance: n(account.availableBalance),
        unrealizedPnl: n(account.totalUnrealizedProfit),
        marginType: this.config.marginType,
        positionMode: this.hedge ? "hedge" : "oneway",
      };
      this.balanceAt = before;
      const alive = new Map<string, OpenOrder>();
      for (const [kind, rows] of [["CONDITIONAL", algos], ["STANDARD", open]] as const) {
        for (const row of rows) {
          const order = this.recordOrder(decodeOrder(row, kind, before), row);
          alive.set(keyFor(order), order);
        }
      }
      this.ordersCache = alive;
      this.orders.bus.commit(emit => this.info("account", { ...this.state }, emit));
    } finally {
      if (!wasBuffering) {
        this.shadowed = undefined;
        for (const row of pending) this.frame(row);
      }
    }
  }

  private async initialize() {
    const mode = await this.signed<{ dualSidePosition: boolean }>("v1/positionSide/dual", {}, "GET", 30);
    this.hedge = mode.dualSidePosition === true;
    await this.refresh();
    const hasExposure = () =>
      this.oneWayExposure ||
      this.view().openOrders.length > 0 ||
      Object.values(this.state.positions).some(pair => pair.long.qty > 0 || pair.short.qty > 0);
    if (this.config.positionMode === "hedge" && !this.hedge) {
      if (hasExposure()) {
        throw new Fault(422, "ACCOUNT_INCOMPATIBLE", "Hedge mode is disabled while the account has exchange exposure");
      }
      await this.signed("v1/positionSide/dual", { dualSidePosition: true }, "POST");
      this.hedge = true;
    } else if (this.config.positionMode === "oneway" && this.hedge) {
      if (hasExposure()) {
        throw new Fault(422, "ACCOUNT_INCOMPATIBLE", "One-way mode is disabled while the account has exchange exposure");
      }
      await this.signed("v1/positionSide/dual", { dualSidePosition: false }, "POST");
      this.hedge = false;
    }
    this.state.positionMode = this.hedge ? "hedge" : "oneway";
    await this.tuneSymbols();
  }

  private async tuneSymbols() {
    for (const ticker of [...this.tuning]) {
      if (!this.config.allowedSymbols.includes(ticker)) { this.tuning.delete(ticker); continue; }
      const rules = await this.market.restProxy.rules(ticker, this.env);
      if (!isPerpetualContract(rules.contractType) || rules.status !== "TRADING") {
        throw new Fault(422, "ACCOUNT_INCOMPATIBLE", "Symbol is not a trading perpetual: " + ticker);
      }
      const target = this.config;
      const configs = await this.signed<Row[]>("v1/symbolConfig", { symbol: ticker }, "GET", 5);
      const row = configs.find(item => item.symbol === ticker);
      if (!row) throw new Fault(503, "RECONCILING", "Missing symbol configuration for " + ticker);
      const pair = legs(this.state.positions, ticker);
      const busy = !!(pair.long.qty || pair.short.qty || this.view().openOrders.some(order => order.symbol === ticker));
      if (row.marginType !== target.marginType) {
        if (busy) throw new Fault(422, "ACCOUNT_INCOMPATIBLE", "Unexpected margin mode for " + ticker + " with open risk");
        try { await this.signed("v1/marginType", { symbol: ticker, marginType: target.marginType }, "POST"); }
        catch (error) { if (!(error instanceof BinanceError && error.binanceCode === -4046)) throw error; }
      }
      const desired = Math.min(target.initialLeverage, target.risk.maxLeverage);
      this.setLeverage(ticker, n(row.leverage));
      if (!busy && n(row.leverage) !== desired) await this.leverage(ticker, desired);
      this.tuning.delete(ticker);
    }
    this.configured = true;
  }

  reload(next: AccountConfig) {
    for (const ticker of next.allowedSymbols) if (!this.config.allowedSymbols.includes(ticker)) this.tuning.add(ticker);
    for (const ticker of this.tuning) if (!next.allowedSymbols.includes(ticker)) this.tuning.delete(ticker);
    this.config = next;
    if (this.streamReady && this.tuning.size) {
      void (async () => {
        await this.refresh();
        await this.tuneSymbols();
      })().catch(error => this.report(error));
    }
  }

  private window(symbol: string, endpoint: string) {
    return this.db.query<{ cursor_json: string }, string[]>(
      "SELECT cursor_json FROM reconciliation_cursors WHERE mode=? AND account_id=? AND symbol=? AND endpoint=?",
    ).get(this.mode, this.id, symbol, endpoint);
  }

  private cursor(symbol: string, endpoint: string, through: number) {
    this.db.query("INSERT INTO reconciliation_cursors VALUES (?,?,?,?,?) ON CONFLICT(mode,account_id,symbol,endpoint) " +
      "DO UPDATE SET cursor_json=excluded.cursor_json WHERE json_extract(excluded.cursor_json,'$.through')>=json_extract(reconciliation_cursors.cursor_json,'$.through')")
      .run(this.mode, this.id, symbol, endpoint, JSON.stringify({ through }));
  }

  private async history(endpoint: "allAlgoOrders" | "allOrders" | "userTrades", symbol: string) {
    const end = Date.now();
    const previous = this.window(symbol, endpoint);
    const through = previous ? (JSON.parse(previous.cursor_json) as { through: number }).through : end - DAY;
    let start = Math.max(end - 89 * DAY, through - 60_000);
    // Binance /fapi/v1/allAlgoOrders enforces max limit=100 (allOrders/userTrades allow 1000).
    const limit = endpoint === "allAlgoOrders" ? 100 : 1000;
    const load = async (from: number, to: number): Promise<void> => {
      const rows = await this.signed<Row[]>("v1/" + endpoint, { symbol, startTime: from, endTime: to, limit }, "GET", 5);
      if (rows.length >= limit) {
        if (from === to) throw new Fault(503, "RECONCILING", "History exceeded pagination capacity at one exchange timestamp");
        const middle = Math.floor((from + to) / 2);
        await load(from, middle);
        await load(middle + 1, to);
        return;
      }
      this.orders.bus.commit(emit => {
        for (const row of rows) {
          if (endpoint === "userTrades") this.persistFill(row, n(row.time), emit, true);
          else this.persistOrder(decodeOrder(row, endpoint === "allOrders" ? "STANDARD" : "CONDITIONAL"), row, emit, true);
        }
        this.cursor(symbol, endpoint, to);
      }, Math.max(1, rows.length));
    };
    while (start < end) {
      const stop = Math.min(end, start + 7 * DAY - 1);
      await load(start, stop);
      start = stop + 1;
    }
  }

  private async incomes() {
    const endpoint = "income";
    const end = Date.now();
    const old = this.window("*", endpoint);
    let start = Math.max(end - 89 * DAY, (old ? (JSON.parse(old.cursor_json) as { through: number }).through : end - DAY) - 60_000);
    while (start < end) {
      const to = Math.min(end, start + 7 * DAY - 1);
      for (let page = 1; ; page++) {
        const limit = 1000;
        const rows = await this.signed<Row[]>("v1/income", { startTime: start, endTime: to, page, limit }, "GET", 30);
        this.orders.bus.commit(emit => {
          for (const row of rows) this.income(row, emit);
          if (rows.length < limit) this.cursor("*", endpoint, to);
        }, Math.max(1, rows.length));
        if (rows.length < limit) break;
      }
      start = to + 1;
    }
  }

  private userStream<T>(method: string, listenKey?: string) {
    return this.client.request<T>("/fapi/v1/listenKey", { listenKey }, { method, apiKeyOnly: true, priority: true, signal: this.abort.signal });
  }

  private async connect() {
    const { listenKey } = await this.userStream<{ listenKey: string }>("POST");
    if (!listenKey || this.abort.signal.aborted) return;
    const url = this.wsBase + "/private/ws?listenKey=" + encodeURIComponent(listenKey) +
      "&events=ORDER_TRADE_UPDATE/ACCOUNT_UPDATE/ALGO_UPDATE";
    const socket = this.socket = new WebSocket(url) as BunWebSocket;
    this.shadowed = [];
    let opened = false;
    let markOpen!: () => void;
    const open = new Promise<void>(resolve => { markOpen = resolve; });
    let markClosed!: () => void;
    const closed = new Promise<void>(resolve => { markClosed = resolve; });

    // Real connection-level liveness: ONLY updated on open, incoming frames, or WS pong (NEVER by REST PUT listenKey).
    socket.addEventListener("pong", () => {
      if (this.socket === socket) this.privateWsAt = Date.now();
    });
    socket.onopen = () => { opened = true; this.privateWsAt = Date.now(); markOpen(); };
    socket.onerror = () => socket.close();
    socket.onclose = () => { this.streamReady = false; markClosed(); };
    socket.onmessage = event => {
      this.privateWsAt = Date.now();
      try {
        const raw = exchangeJson(String(event.data), true) as Row;
        const row = (raw.data ?? raw) as Row;
        if (row.e === "listenKeyExpired" || raw.code !== undefined) return socket.close();
        if (this.shadowed) {
          if (this.shadowed.length >= 20_000) return socket.close();
          this.shadowed.push(row);
        } else this.frame(row);
      } catch (error) { this.report(error); socket.close(); }
    };

    const expire = setTimeout(() => socket.close(), 23 * 3600_000 + 50 * 60_000);
    // Keepalive listenKey via REST WITHOUT touching privateWsAt!
    const keep = setInterval(() => {
      void this.userStream("PUT", listenKey).catch(() => socket.close());
    }, 25 * 60_000);

    // True WebSocket ping + idle timeout watchdog (reconnects after 90s without real frame/pong).
    let lastPing = Date.now();
    const wsHeartbeat = setInterval(() => {
      if (socket.readyState !== WebSocket.OPEN) return;
      const now = Date.now();
      if (now - this.privateWsAt > 90_000) {
        console.warn("Binance private WS idle timeout, reconnecting", this.id);
        try { socket.close(); } catch {}
        try { socket.terminate?.(); } catch {}
        return;
      }
      if (now - lastPing >= 25_000) {
        lastPing = now;
        try { socket.ping?.(); } catch { socket.close(); }
      }
    }, 15_000);

    let maintenance: ReturnType<typeof setInterval> | undefined;
    try {
      await Promise.race([open, closed, Bun.sleep(10_000)]);
      if (!opened || socket.readyState !== WebSocket.OPEN) throw new Fault(503, "UNAVAILABLE", "Binance private stream did not connect");
      await this.initialize();
      const captured = [...new Set([
        ...this.config.allowedSymbols,
        ...this.view().openOrders.map(order => order.symbol),
        ...this.orders.unsettled(this).map(order => order.symbol),
      ])];
      for (const symbol of captured) {
        for (const endpoint of ["allAlgoOrders", "allOrders", "userTrades"] as const) await this.history(endpoint, symbol);
        if (socket.readyState !== WebSocket.OPEN) throw new Error("Private stream disconnected during history replay");
      }
      await this.incomes();
      await this.orders.reconcileIntents(this);
      for (const intent of this.orders.priorOpen(this)) {
        const checked = await this.queryOrder(intent.symbol, intent.order_kind, intent.exchange_client_id);
        if (checked) this.recordOrder(checked, {});
      }
      await this.refresh();
      const pending = this.shadowed ?? [];
      this.shadowed = undefined;
      for (const frame of pending) this.frame(frame);
      if (socket.readyState !== WebSocket.OPEN) throw new Error("Private stream disconnected during reconciliation");
      this.streamReady = true;
      this.error = undefined;

      // Periodic maintenance runs OUTSIDE orders.serial so live submit/cancel are never stalled!
      let running = false;
      maintenance = setInterval(() => {
        if (running || !this.streamReady) return;
        running = true;
        void (async () => {
          if (this.tuning.size) await this.tuneSymbols();
          await this.incomes();
          for (const symbol of new Set(this.orders.unsettled(this).map(intent => intent.symbol))) {
            await this.history("allAlgoOrders", symbol);
            await this.history("allOrders", symbol);
            await this.history("userTrades", symbol);
          }
          await this.orders.reconcileIntents(this);
          await this.refresh();
        })().catch(error => this.report(error)).finally(() => { running = false; });
      }, 120_000);

      await closed;
      if (!this.abort.signal.aborted) throw new Error("Binance private stream disconnected");
    } finally {
      clearTimeout(expire);
      clearInterval(keep);
      clearInterval(wsHeartbeat);
      clearInterval(maintenance);
      clearTimeout(this.accountSyncTimer);
      this.accountSyncTimer = undefined;
      this.streamReady = false;
      this.shadowed = undefined;
      socket.close();
      this.socket = undefined;
    }
  }

  private report(error: unknown) {
    if (this.abort.signal.aborted) return;
    const message = (error as Error).message;
    if (message === this.error) return;
    this.error = message;
    this.orders.bus.publish("sys.alert", "account:" + this.id, {
      level: "warn",
      title: "Binance account needs reconciliation",
      mode: this.mode,
      accountId: this.id,
      body: message,
    });
  }

  async run() {
    let attempt = 0;
    while (!this.abort.signal.aborted) {
      const before = Date.now();
      try { await this.connect(); } catch (error) { this.report(error); }
      if (Date.now() - before > 60_000) attempt = 0;
      if (!this.abort.signal.aborted) await Bun.sleep([1000, 2000, 5000, 15_000][Math.min(attempt++, 3)]);
    }
  }

  close() {
    clearTimeout(this.accountSyncTimer);
    this.abort.abort();
    this.socket?.close();
  }

  async submit(order: NormalizedOrder, exchangeId: string) {
    if (!this.configured) throw new Fault(503, "RECONCILING", "Account configuration has not been verified");
    if (!this.modeCompatible()) {
      throw new Fault(422, "ACCOUNT_INCOMPATIBLE", `Account position mode (${this.hedge ? "hedge" : "oneway"}) does not match configured ${this.config.positionMode}`);
    }
    const closing = isClosing(order.side, order.positionSide);
    const isClosePos = "closePosition" in order && order.closePosition === true;
    const common = {
      symbol: order.symbol,
      side: order.side,
      positionSide: this.hedge ? order.positionSide : "BOTH",
      reduceOnly: !this.hedge && closing && !isClosePos ? true : undefined,
      type: order.type,
      quantity: isClosePos ? undefined : order.qty,
      price: "price" in order ? order.price : undefined,
      timeInForce: "timeInForce" in order ? order.timeInForce : undefined,
    };
    const priority = closing;
    let raw: Row;
    if (order.kind === "CONDITIONAL") {
      raw = await this.signed<Row>("v1/algoOrder", {
        ...common,
        algoType: "CONDITIONAL",
        clientAlgoId: exchangeId,
        closePosition: isClosePos ? true : undefined,
        workingType: "workingType" in order ? order.workingType : undefined,
        triggerPrice: "triggerPrice" in order ? order.triggerPrice : undefined,
        callbackRate: "callbackRate" in order ? order.callbackRate : undefined,
        activatePrice: "activationPrice" in order ? order.activationPrice : undefined,
        // Forward priceProtect across ALL conditional order types.
        priceProtect: "priceProtect" in order ? order.priceProtect : undefined,
      }, "POST", 1, priority, true);
    } else {
      raw = await this.signed<Row>("v1/order", { ...common, newClientOrderId: exchangeId }, "POST", 1, priority, true);
    }
    return this.recordOrder(decodeOrder(raw, order.kind), raw);
  }

  async queryOrder(symbol: string, kind: OpenOrder["kind"], exchangeId: string) {
    try {
      const raw = kind === "STANDARD"
        ? await this.signed<Row>("v1/order", { symbol, origClientOrderId: exchangeId }, "GET", 1, true)
        : await this.signed<Row>("v1/algoOrder", { clientAlgoId: exchangeId }, "GET", 1, true);
      return decodeOrder(raw, kind);
    } catch (error) {
      if (error instanceof BinanceError && [-2011, -2013].includes(error.binanceCode ?? 0)) return null;
      throw error;
    }
  }

  async cancel(order: OpenOrder) {
    const conditional = order.kind === "CONDITIONAL";
    try {
      const raw = conditional
        ? await this.signed<Row>("v1/algoOrder", { algoId: order.algoId }, "DELETE", 1, true, true)
        : await this.signed<Row>("v1/order", { symbol: order.symbol, orderId: order.exchangeOrderId }, "DELETE", 1, true, true);
      const next = conditional ? { ...order, status: "CANCELED", updatedAt: Date.now() } : decodeOrder(raw, order.kind);
      return this.recordOrder(next, raw);
    } catch (error) {
      if (!(error instanceof BinanceError && [-2011, -2013].includes(error.binanceCode ?? 0))) throw error;
      await this.refresh();
      if (this.view().openOrders.some(item => keyFor(item) === keyFor(order))) throw error;
      return { ...order, status: "NOT_OPEN" };
    }
  }

  async cancelAll(symbol: string, conditional: boolean) {
    await this.signed("v1/allOpenOrders", { symbol }, "DELETE", 1, true, true);
    if (conditional) await this.signed("v1/algoOpenOrders", { symbol }, "DELETE", 1, true, true);
    await this.refresh();
  }

  private setLeverage(symbol: string, value: number) {
    this.state.leverages[symbol] = value;
    const existing = this.state.positions[symbol];
    if (existing) this.state.positions[symbol] = { long: { ...existing.long, leverage: value }, short: { ...existing.short, leverage: value } };
  }

  async leverage(symbol: string, value: number) {
    const raw = await this.signed<{ leverage: number }>("v1/leverage", { symbol, leverage: value }, "POST", 1);
    this.setLeverage(symbol, raw.leverage);
  }
}
