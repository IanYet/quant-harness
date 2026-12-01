import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { createServer } from "node:net";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AccountFullState, ExchangeSymbolInfo, OpenOrder } from "@quant/tools";
import { serviceAuth } from "../src/shared/auth";
import type { HarnessConfig } from "../src/shared/config";
import { initLayout, socketPath } from "../src/shared/config";
import { openDb } from "../src/shared/db";
import { call } from "../src/shared/uds";
import { startAdmin, Control } from "../src/core/admin-server";
import { BinanceAccount } from "../src/core/binance/account-client";
import { MarketRest } from "../src/core/binance/market-rest";
import { PublicMarket } from "../src/core/binance/public-ws";
import { WeightBucket } from "../src/core/binance/signer";
import { WsChannel } from "../src/core/binance/ws-channel";
import { Checkpoints } from "../src/core/checkpoint";
import schema from "../src/core/core.sql" with { type: "text" };
import { EventBus } from "../src/core/event-bus";
import { accountKey, emptyLeg } from "../src/core/gateway";
import type { ExchangeAccount, Markets } from "../src/core/gateway";
import { CoreNotifier } from "../src/core/notify";
import { Orders } from "../src/core/orders";
import { checkExposure, normalizeOrder, validateFilters } from "../src/core/risk";
import { startRuntime } from "../src/core/runtime-server";
import { planCancel, Supervisor } from "../src/core/supervisor";
import { T3WebhookDispatcher } from "../src/core/t3-webhook";
import { buildManagedScript } from "../src/shared/script-builder";
import { openStorage } from "../src/storage/db";
import { writeLedger, writeTimeseries } from "../src/storage/ingestor";

const btcRules: ExchangeSymbolInfo = {
  symbol: "BTCUSDT",
  status: "TRADING",
  contractType: "PERPETUAL",
  baseAsset: "BTC",
  quoteAsset: "USDT",
  marginAsset: "USDT",
  filters: [
    { filterType: "LOT_SIZE", minQty: "0.001", maxQty: "1000", stepSize: "0.001" },
    { filterType: "MARKET_LOT_SIZE", minQty: "0.001", maxQty: "100", stepSize: "0.001" },
    { filterType: "PRICE_FILTER", minPrice: "1", maxPrice: "1000000", tickSize: "0.1" },
    { filterType: "MIN_NOTIONAL", notional: "5" },
    { filterType: "PERCENT_PRICE", multiplierUp: "1.05", multiplierDown: "0.95" },
  ],
};

async function workspace() {
  const dir = await mkdtemp(join(tmpdir(), "quant-v2-core-"));
  await initLayout(dir);
  return dir;
}

function mockAccount(mode: "live" | "shadow", id: string, overrides: Partial<ExchangeAccount> = {}): ExchangeAccount {
  let seq = 1;
  const openOrders: OpenOrder[] = [];
  const state: AccountFullState = {
    accountId: id,
    mode,
    walletBalance: 10_000,
    availableBalance: 10_000,
    unrealizedPnl: 0,
    marginType: "CROSSED",
    leverages: { BTCUSDT: 5, SOLUSDT: 5 },
    reconciling: false,
    openOrders,
    positions: {
      BTCUSDT: { long: emptyLeg("BTCUSDT", "LONG", 5), short: emptyLeg("BTCUSDT", "SHORT", 5) },
      SOLUSDT: { long: emptyLeg("SOLUSDT", "LONG", 5), short: emptyLeg("SOLUSDT", "SHORT", 5) },
    },
  };
  return {
    mode,
    id,
    config: {
      allowedSymbols: ["BTCUSDT", "SOLUSDT"],
      marginType: "CROSSED",
      positionMode: "auto",
      initialLeverage: 5,
      risk: { maxLeverage: 20, maxOrdersPerMin: 60 },
      labels: [],
    },
    view: () => ({ ...state, openOrders: [...openOrders] }),
    healthy: () => ({ ready: true, privateWsAt: Date.now() }),
    rules: async () => btcRules,
    mark: () => ({ price: 60_000, ts: Date.now() }),
    refresh: async () => {},
    submit: async (order, exchangeId) => {
      const created: OpenOrder = {
        kind: order.kind,
        symbol: order.symbol,
        side: order.side,
        positionSide: order.positionSide,
        orderType: order.type,
        status: "NEW",
        qty: "closePosition" in order && order.closePosition ? 0 : (order.qty ?? 0),
        closePosition: "closePosition" in order ? order.closePosition : undefined,
        price: "price" in order ? order.price : undefined,
        triggerPrice: "triggerPrice" in order ? order.triggerPrice : undefined,
        exchangeOrderId: order.kind === "STANDARD" ? String(seq++) : undefined,
        algoId: order.kind === "CONDITIONAL" ? String(seq++) : undefined,
        exchangeClientId: exchangeId,
        clientOrderId: order.clientOrderId,
        source: "strategy",
        createdAt: Date.now(),
        updatedAt: Date.now(),
      };
      openOrders.push(created);
      return created;
    },
    queryOrder: async () => null,
    cancel: async order => {
      const idx = openOrders.indexOf(order);
      if (idx >= 0) openOrders.splice(idx, 1);
      return { ...order, status: "CANCELED", updatedAt: Date.now() };
    },
    cancelAll: async () => { openOrders.length = 0; },
    leverage: async (sym, val) => { state.leverages[sym] = val; },
    close: () => {},
    ...overrides,
  };
}

test("minimalist hard risk allows full-account orders and validates exchange filters + closePosition", () => {
  const account = mockAccount("live", "main");
  account.view().positions.BTCUSDT.long.qty = 2;

  // All-in $1,200,000 notional order is NOT blocked (no maxOrderNotionalUsd cap!).
  const allIn = normalizeOrder({ action: "openShort", params: { type: "MARKET", qty: 20, clientOrderId: "allin-1" } }, "BTCUSDT");
  expect(() => validateFilters(allIn, btcRules, 60_000)).not.toThrow();
  expect(() => checkExposure(allIn, account, false, 30_000)).not.toThrow();

  // Exchange filter rejections: MIN_NOTIONAL, PERCENT_PRICE, PRICE_FILTER, MARKET_LOT_SIZE.
  const tiny = normalizeOrder({ action: "openLong", params: { type: "MARKET", qty: 0.001, clientOrderId: "tiny-1" } }, "BTCUSDT");
  expect(() => validateFilters(tiny, btcRules, 1000)).toThrow(expect.objectContaining({ code: "INVALID_ORDER" })); // 1 USDT < 5

  const badPercent = normalizeOrder({ action: "openLong", params: { type: "LIMIT", qty: 0.01, price: 70_000, clientOrderId: "pct-1" } }, "BTCUSDT");
  expect(() => validateFilters(badPercent, btcRules, 60_000)).toThrow(expect.objectContaining({ code: "INVALID_ORDER" })); // > 1.05x mark

  const badTick = normalizeOrder({ action: "openLong", params: { type: "LIMIT", qty: 0.01, price: 60_000.05, clientOrderId: "tick-1" } }, "BTCUSDT");
  expect(() => validateFilters(badTick, btcRules, 60_000)).toThrow(expect.objectContaining({ code: "INVALID_ORDER" }));

  // closePosition: true works on closing STOP_MARKET / TAKE_PROFIT_MARKET without qty, passes under Kill Switch!
  const closePosStop = normalizeOrder({
    action: "closeLong",
    params: { type: "STOP_MARKET", triggerPrice: 58_000, closePosition: true, priceProtect: true, clientOrderId: "sl-all" },
  }, "BTCUSDT");
  expect(() => validateFilters(closePosStop, btcRules, 60_000)).not.toThrow();
  expect(() => checkExposure(closePosStop, account, true, 30_000)).not.toThrow();

  // closePosition rejected on opening orders or with qty.
  expect(() => normalizeOrder({
    action: "openLong",
    params: { type: "STOP_MARKET", triggerPrice: 61_000, closePosition: true, clientOrderId: "bad-cp" },
  }, "BTCUSDT")).toThrow();

  // Kill Switch blocks opening orders.
  expect(() => checkExposure(allIn, account, true, 30_000)).toThrow(expect.objectContaining({ code: "KILL_SWITCH_ACTIVE" }));
});

test("mainnet and testnet WeightBuckets are strictly isolated", () => {
  const mainnet = new WeightBucket(100, 10);
  const testnet = new WeightBucket(100, 10);
  const rest = new MarketRest({
    mainnetRest: "https://fapi.binance.com",
    mainnetWs: "wss://fstream.binance.com",
    testnetRest: "https://demo-fapi.binance.com",
    testnetWs: "wss://demo-fstream.binance.com",
    ipWeightLimitPerMin: 100,
    publicRestCacheTtlMs: {},
  }, "BTCUSDT", { mainnet, testnet });

  // Trigger a 429 cooldown + exhaust weight on testnet.
  testnet.observe(new Headers({ "retry-after": "60" }), 429, Math.floor(Date.now() / 60_000));
  expect(() => rest.clients.testnet.bucket.take(1, true)).toThrow(expect.objectContaining({ code: "RATE_LIMITED" }));
  // Mainnet bucket remains completely unaffected!
  expect(() => rest.clients.mainnet.bucket.take(50, false)).not.toThrow();
});

test("WsChannel refreshes activity on real pong and self-heals on blackholed silent connection", async () => {
  // 1. Responsive WS server: pong keeps connection alive without reconnecting.
  let liveConnections = 0;
  const healthyServer = Bun.serve({
    port: 0,
    fetch(req, srv) { if (srv.upgrade(req)) return; return new Response("ok"); },
    websocket: {
      open() { liveConnections++; },
      message() {},
    },
  });
  const healthyChannel = new WsChannel(
    `ws://127.0.0.1:${healthyServer.port}/ws`,
    () => {},
    undefined,
    undefined,
    { pingIntervalMs: 60, idleTimeoutMs: 180, connectTimeoutMs: 1000, reconnectDelaysMs: [50, 100] },
  );
  try {
    healthyChannel.set(["btcusdt@bookTicker"]);
    await Bun.sleep(130);
    expect(liveConnections).toBe(1);
    const firstActivity = healthyChannel.lastActivityAt;
    await Bun.sleep(150);
    expect(healthyChannel.lastActivityAt).toBeGreaterThan(firstActivity);
    expect(liveConnections).toBe(1);
  } finally {
    healthyChannel.close();
    healthyServer.stop(true);
  }

  // 2. Blackholed WS server (completes 101 handshake then ignores all pings/frames): must detect idle timeout and reconnect!
  let blackholeConnections = 0;
  const sockets = new Set<import("node:net").Socket>();
  const blackhole = createServer(sock => {
    sockets.add(sock);
    sock.on("close", () => sockets.delete(sock));
    let upgraded = false;
    sock.on("data", chunk => {
      if (upgraded) return; // Drop all subsequent WS ping/subscribe frames!
      const req = chunk.toString("utf8");
      const key = /Sec-WebSocket-Key:\s*(\S+)/i.exec(req)?.[1];
      if (!key) return;
      upgraded = true;
      blackholeConnections++;
      const accept = createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
      sock.write(
        "HTTP/1.1 101 Switching Protocols\r\n" +
        "Upgrade: websocket\r\n" +
        "Connection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
      );
    });
  });
  await new Promise<void>(resolve => blackhole.listen(0, "127.0.0.1", resolve));
  const port = (blackhole.address() as { port: number }).port;
  const staleChannel = new WsChannel(
    `ws://127.0.0.1:${port}/ws`,
    () => {},
    undefined,
    undefined,
    { pingIntervalMs: 50, idleTimeoutMs: 160, connectTimeoutMs: 1000, reconnectDelaysMs: [40, 80] },
  );
  try {
    staleChannel.set(["btcusdt@bookTicker"]);
    for (let i = 0; i < 30 && blackholeConnections < 2; i++) await Bun.sleep(50);
    expect(blackholeConnections).toBeGreaterThanOrEqual(2);
  } finally {
    staleChannel.close();
    for (const s of sockets) s.destroy();
    await new Promise<void>(resolve => blackhole.close(() => resolve()));
  }
});

test("reconciliation does not block live order submit on orders.serial, and shadow marketSource routes snapshot/stream", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  const bus = new EventBus(db);
  const demo = mockAccount("shadow", "demo");
  const orders = new Orders(bus, new Map([[accountKey("shadow", "demo"), demo]]), 30_000);
  const checkpoints = new Checkpoints(dir, bus);
  const cfg = {
    dataDir: dir, secretsDir: dir, defaultSymbol: "BTCUSDT", symbols: ["BTCUSDT"],
    liveAccounts: {}, shadowAccounts: { demo: demo.config }, shadowMarketSource: "testnet",
    binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1000, publicRestCacheTtlMs: {} },
    im: {}, t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 }, watchdog: {},
  } as HarnessConfig;
  const supervisor = new Supervisor(cfg, bus, orders, checkpoints);
  const t3 = new T3WebhookDispatcher(db, cfg);
  const seenEnvs: string[] = [];
  const markets: Markets = {
    snapshot: (sym, env) => { seenEnvs.push(env ?? "mainnet"); return { symbol: sym, mark: { symbol: sym, markPrice: env === "testnet" ? 70_000 : 60_000, indexPrice: 60_000, fundingRate: 0, nextFundingTime: 0, eventTs: Date.now() } }; },
    rest: async () => [],
    health: () => ({ freshness: {} }),
  };
  const runtime = await startRuntime(supervisor, markets, t3);
  try {
    // 1. Slow background reconcileIntents (runs outside orders.serial) does NOT block live order submission!
    let finishReconcile!: () => void;
    const slowAcct = mockAccount("shadow", "demo", {
      queryOrder: () => new Promise(resolve => { finishReconcile = () => resolve(null); }),
    });
    orders.accounts.set(accountKey("shadow", "demo"), slowAcct);
    db.query(
      "INSERT INTO order_intents(mode,account_id,symbol,owner_scope,client_order_id,order_kind,source,exchange_client_id,request_json,run_id,status,created_at,updated_at) " +
      "VALUES ('shadow','demo','BTCUSDT','r-old','unk-1','STANDARD','strategy','qh_slow','{}','r-old','unknown',?,?)",
    ).run(Date.now(), Date.now());
    const bgReconcile = orders.reconcileIntents(slowAcct);
    await Bun.sleep(20);
    const fastSubmit = await orders.submit(
      "shadow", "demo",
      normalizeOrder({ action: "openLong", params: { type: "MARKET", qty: 0.1, clientOrderId: "fast-1" } }, "BTCUSDT"),
      { source: "strategy", runId: "r-live", epoch: 1 },
    );
    expect(fastSubmit.status).toBe("accepted");
    finishReconcile();
    await bgReconcile;

    // 2. Shadow run with marketSource='testnet' reads testnet snapshot by default!
    const draft = `import { harness } from "@quant/tools";\nharness.onHandover(() => {});\nawait new Promise(() => {});\n`;
    await writeFile(join(dir, "strategies/_drafts/shadow-src.ts"), draft);
    const run = await supervisor.start({ mode: "shadow", draftPath: "shadow-src.ts", marketSource: "testnet" });
    const session = [...supervisor.sessions.values()].find(s => s.runId === run.runId)!;
    expect(session.marketSource).toBe("testnet");
    const snap = await call<{ mark: { markPrice: number } }>(socketPath(dir, "runtime"), "/v1/market/snapshot?symbol=BTCUSDT", { token: session.token });
    expect(snap.mark.markPrice).toBe(70_000);
    expect(seenEnvs).toContain("testnet");
    await supervisor.shutdown();
  } finally {
    await runtime.stop(true);
    await checkpoints.drain();
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
}, 15_000);

test("ACCOUNT_UPDATE recalculates multi-asset availableBalance and liquidationPrice immediately", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  const bus = new EventBus(db);
  const buckets = { mainnet: new WeightBucket(1000), testnet: new WeightBucket(1000) };
  const cfg = {
    dataDir: dir, secretsDir: dir, defaultSymbol: "BTCUSDT", symbols: ["BTCUSDT"],
    binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1000, publicRestCacheTtlMs: {} },
    liveAccounts: {}, shadowAccounts: {}, shadowMarketSource: "testnet", im: {},
    t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 }, watchdog: {},
  } as HarnessConfig;
  const market = new PublicMarket(cfg, bus, buckets);
  const orders = new Orders(bus, new Map(), 30_000);
  const acct = new BinanceAccount("live", "main", {
    allowedSymbols: ["BTCUSDT"], marginType: "CROSSED", positionMode: "auto", initialLeverage: 10,
    risk: { maxLeverage: 20, maxOrdersPerMin: 30 }, labels: [],
  }, cfg.binance, { apiKey: "k", apiSecret: "s" }, buckets.mainnet, market, orders);
  try {
    // Non-USDT quote asset (USDC) + USDT balance, opening a 1 BTC LONG at 60,000 with 10x leverage.
    acct.handlePrivateFrame({
      e: "ACCOUNT_UPDATE",
      E: Date.now(),
      T: Date.now(),
      a: {
        B: [
          { a: "USDT", wb: "8000", cw: "8000" },
          { a: "USDC", wb: "2000", cw: "2000" },
        ],
        P: [
          { s: "BTCUSDT", ps: "LONG", pa: "1", ep: "60000", up: "500", mp: "60500", leverage: "10" },
        ],
      },
    });
    const view = acct.view();
    expect(view.walletBalance).toBe(10_000);
    // Initial margin = 1 * 60000 / 10 = 6000 -> availableBalance = 10000 + 500 - 6000 = 4500.
    expect(view.availableBalance).toBeCloseTo(4500, 0);
    expect(view.positions.BTCUSDT.long.liquidationPrice).toBeGreaterThan(0);
    expect(view.positions.BTCUSDT.long.liquidationPrice).toBeLessThan(60_000);

    // Closing position resets liquidationPrice to 0 and restores availableBalance!
    const later = Date.now() + 1000;
    acct.handlePrivateFrame({
      e: "ACCOUNT_UPDATE",
      E: later,
      T: later,
      a: {
        B: [{ a: "USDT", wb: "8500", cw: "8500" }, { a: "USDC", wb: "2000", cw: "2000" }],
        P: [{ s: "BTCUSDT", ps: "LONG", pa: "0", ep: "0", up: "0" }],
      },
    });
    const closed = acct.view();
    expect(closed.positions.BTCUSDT.long.liquidationPrice).toBe(0);
    expect(closed.availableBalance).toBe(10_500);
  } finally {
    acct.close();
    market.close();
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("order_intents isolates clientOrderId across runs, resolves >7d unknown intents, and manual unknown never blocks strategy stop", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  const bus = new EventBus(db);
  const acct = mockAccount("live", "main");
  const orders = new Orders(bus, new Map([[accountKey("live", "main"), acct]]), 30_000);
  try {
    const orderA = normalizeOrder({ action: "openLong", params: { type: "LIMIT", qty: 0.1, price: 59_000, clientOrderId: "entry-1" } }, "BTCUSDT");
    const orderB = normalizeOrder({ action: "openShort", params: { type: "LIMIT", qty: 0.2, price: 61_000, clientOrderId: "entry-1" } }, "BTCUSDT");

    // Two different runs reusing the SAME clientOrderId "entry-1" with different params succeed without INTENT_CONFLICT!
    const res1 = await orders.submit("live", "main", orderA, { source: "strategy", runId: "run-1", epoch: 1 });
    const res2 = await orders.submit("live", "main", orderB, { source: "strategy", runId: "run-2", epoch: 2 });
    expect(res1.exchangeClientId).not.toBe(res2.exchangeClientId);
    expect(res1.order?.side).toBe("BUY");
    expect(res2.order?.side).toBe("SELL");

    // Same run with different params STILL triggers INTENT_CONFLICT!
    await expect(orders.submit("live", "main", orderB, { source: "strategy", runId: "run-1", epoch: 1 }))
      .rejects.toMatchObject({ code: "INTENT_CONFLICT" });

    // Insert an old (>7 day) unknown intent for run-old + a fresh unknown manual intent.
    const eightDaysAgo = Date.now() - 8 * 86_400_000;
    db.query(
      "INSERT INTO order_intents(mode,account_id,symbol,owner_scope,client_order_id,order_kind,source,exchange_client_id,request_json,run_id,status,created_at,updated_at) " +
      "VALUES ('live','main','BTCUSDT','run-old','old-1','STANDARD','strategy','qh_old','{}','run-old','unknown',?,?)",
    ).run(eightDaysAgo, eightDaysAgo);
    db.query(
      "INSERT INTO order_intents(mode,account_id,symbol,owner_scope,client_order_id,order_kind,source,exchange_client_id,request_json,run_id,status,created_at,updated_at) " +
      "VALUES ('live','main','BTCUSDT','manual','man-unk','STANDARD','manual','qh_manual_unk','{}',NULL,'unknown',?,?)",
    ).run(Date.now(), Date.now());

    // >7d unknown intent resolves to rejected (ORDER_EXPIRED_UNKNOWN) instead of deadlocking forever!
    await orders.reconcileIntents(acct, "run-old");
    const resolved = orders.status("live", "main", "BTCUSDT", "run-old", "old-1");
    expect(resolved.status).toBe("rejected");

    // Unrelated manual unknown order does NOT block settle() for run-2!
    await expect(orders.settle(acct, "run-2")).resolves.toBeUndefined();
  } finally {
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("bookTicker and markPrice use zero-SQLite coalescing channel, and bus.prune() cleans TTL tables", async () => {
  const dir = await workspace();
  const storage = openStorage(dir);
  const db = openDb(join(dir, "state/core.db"), schema);
  try {
    const bus = new EventBus(db, 10, 4);
    const seqBefore = bus.watermark;

    // Publish 50 rapid bookTicker & markPrice frames — seq and critical_events MUST NOT move!
    for (let i = 1; i <= 50; i++) {
      bus.publishLatest("market.book_ticker", "binance.mainnet", "BTCUSDT", { symbol: "BTCUSDT", bid: 60000 + i, ask: 60001 + i });
      bus.publishLatest("market.mark_price", "binance.mainnet", "BTCUSDT", { symbol: "BTCUSDT", markPrice: 60000 + i });
    }
    expect(bus.watermark).toBe(seqBefore);
    expect(db.query("SELECT COUNT(*) AS n FROM critical_events").get()).toEqual({ n: 0 });
    expect(db.query("SELECT consumer FROM consumer_ack").all()).toEqual([{ consumer: "storage" }]);

    // Subscriber receives coalesced latest snapshot (50), not 50 stale frames!
    const { frames, close } = bus.follow({ topics: ["market.book_ticker"] });
    try {
      const first = (await frames.next()).value;
      expect(first).toMatchObject({ coalesced: true, topic: "market.book_ticker", payload: { bid: 60050 } });
      // While consumer hasn't pulled, 10 more updates coalesce into only the newest!
      for (let i = 51; i <= 60; i++) {
        bus.publishLatest("market.book_ticker", "binance.mainnet", "BTCUSDT", { symbol: "BTCUSDT", bid: 60000 + i, ask: 60001 + i });
      }
      const next = (await frames.next()).value;
      expect(next).toMatchObject({ coalesced: true, topic: "market.book_ticker", payload: { bid: 60060 } });
    } finally { close(); }

    // Ordered critical events + TTL cleanup across all tables.
    const oldTs = Date.now() - 40 * 86_400_000;
    const ev = bus.publish("sys.operation", "cli", { operationId: "op1", action: "reload", actor: "u", source: "cli", result: "ok" }, oldTs);
    writeLedger(storage.ledger, [ev], ev.seq);
    writeTimeseries(storage.timeseries, [ev], ev.seq);
    bus.ack("storage", ev.seq);
    db.query("INSERT INTO private_event_keys VALUES ('old-k', ?)").run(oldTs);
    db.query(
      "INSERT INTO active_runs(run_id,mode,run_kind,epoch,target_json,code_hash,artifact_path,capabilities_json,namespace,persistent,status,started_at,ended_at) " +
      "VALUES ('old-run','watcher','watcher',0,'{}','h','/a','{}','ns',0,'stopped',?,?)",
    ).run(oldTs, oldTs);
    db.query(
      "INSERT INTO order_intents(mode,account_id,symbol,owner_scope,client_order_id,order_kind,source,exchange_client_id,request_json,status,created_at,updated_at) " +
      "VALUES ('live','main','BTCUSDT','old-run','c1','STANDARD','strategy','qh_c1','{}','rejected',?,?)",
    ).run(oldTs, oldTs);

    const pruned = bus.prune();
    expect(pruned.criticalEvents).toBe(1);
    expect(pruned.privateEventKeys).toBe(1);
    expect(pruned.activeRuns).toBe(1);
    expect(pruned.orderIntents).toBe(1);
  } finally {
    storage.close();
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("admin-server hard-blocks actor=auto and QUANT_READONLY=1 on live writes while allowing reads and notify", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  const bus = new EventBus(db);
  const acct = mockAccount("live", "main");
  const orders = new Orders(bus, new Map([[accountKey("live", "main"), acct]]), 30_000);
  const checkpoints = new Checkpoints(dir, bus);
  const cfg = {
    dataDir: dir, secretsDir: dir, defaultSymbol: "BTCUSDT", symbols: ["BTCUSDT"],
    liveAccounts: { main: acct.config }, shadowAccounts: {}, shadowMarketSource: "testnet",
    binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1000, publicRestCacheTtlMs: {} },
    im: {}, t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 }, watchdog: {},
  } as HarnessConfig;
  const auth = await serviceAuth(dir);
  const supervisor = new Supervisor(cfg, bus, orders, checkpoints);
  const control = new Control(supervisor);
  const notifier = new CoreNotifier(db, { telegram: undefined, feishu: undefined });
  const t3 = new T3WebhookDispatcher(db, cfg);
  const markets: Markets = {
    snapshot: () => ({ symbol: "BTCUSDT" }),
    rest: async () => [],
    health: () => ({ freshness: {} }),
  };
  const admin = await startAdmin(control, auth, markets, notifier, t3, () => ({ ok: true }), async () => ({ reloaded: true }));
  try {
    const sock = socketPath(dir, "admin");
    const tok = auth.token("cli");

    // actor=auto is HARD REJECTED on all live mutations!
    await expect(call(sock, "/v1/live/start", {
      method: "POST", token: tok, headers: { "x-quant-actor": "auto" },
      body: { accountId: "main", strategyId: "grid@v1" },
    })).rejects.toMatchObject({ status: 403, code: "READONLY_ACTOR" });

    await expect(call(sock, "/v1/plans/start", {
      method: "POST", token: tok, headers: { "x-quant-actor": "auto" },
      body: { accountId: "main", planPath: "p.ts" },
    })).rejects.toMatchObject({ status: 403, code: "READONLY_ACTOR" });

    await expect(call(sock, "/v1/accounts/main/manual-order", {
      method: "POST", token: tok, headers: { "x-quant-actor": "trader", "x-quant-readonly": "1" },
      body: { action: "openLong", params: { type: "MARKET", qty: 0.1, clientOrderId: "m1" } },
    })).rejects.toMatchObject({ status: 403, code: "READONLY_ACTOR" });

    await expect(call(sock, "/v1/risk/kill-switch", {
      method: "POST", token: tok, headers: { "x-quant-actor": "auto:webhook" },
      body: { scope: "main" },
    })).rejects.toMatchObject({ status: 403, code: "READONLY_ACTOR" });

    // Reads & notify STILL WORK for actor=auto!
    expect(await call(sock, "/v1/accounts", { token: tok, headers: { "x-quant-actor": "auto" } })).toHaveLength(1);
    expect(await call(sock, "/v1/notify", {
      method: "POST", token: tok, headers: { "x-quant-actor": "auto", "x-quant-readonly": "1" },
      body: { level: "info", title: "Review", body: "Done" },
    })).toHaveProperty("seq");

    // Interactive human actor executes manual trade directly (zero friction, no proposal!).
    const placed = await call(sock, "/v1/accounts/main/manual-order", {
      method: "POST", token: tok, headers: { "x-quant-actor": "trader" },
      body: { action: "openLong", params: { type: "MARKET", qty: 0.1, clientOrderId: "human-1" }, reason: "Confirmed in T3" },
    });
    expect(placed).toMatchObject({ status: "accepted", clientOrderId: "human-1" });

    // Refusals were audited in sys.operation.
    const audits = bus.replay("sys.operation", 0, bus.watermark);
    expect(audits.filter(a => a.payload.result === "READONLY_ACTOR").length).toBe(4);
  } finally {
    await admin.stop(true);
    await checkpoints.drain();
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("tactical plan snapshot + harness.complete() releases account lock, shutdown saves checkpoint, and crash breaker trips", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  const bus = new EventBus(db);
  const acct = mockAccount("live", "main");
  const orders = new Orders(bus, new Map([[accountKey("live", "main"), acct]]), 30_000);
  const checkpoints = new Checkpoints(dir, bus);
  const cfg = {
    dataDir: dir, secretsDir: dir, defaultSymbol: "BTCUSDT", symbols: ["BTCUSDT"],
    liveAccounts: { main: acct.config }, shadowAccounts: {}, shadowMarketSource: "testnet",
    binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1000, publicRestCacheTtlMs: {} },
    im: {}, t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 }, watchdog: {},
  } as HarnessConfig;
  const supervisor = new Supervisor(cfg, bus, orders, checkpoints, { maxRestarts: 2, backoffMs: [50, 50] });
  const t3 = new T3WebhookDispatcher(db, cfg);
  const markets: Markets = { snapshot: () => ({ symbol: "BTCUSDT" }), rest: async () => [], health: () => ({ freshness: {} }) };
  const runtime = await startRuntime(supervisor, markets, t3);

  try {
    // 1. Tactical plan executes order, saves state, calls harness.complete() -> releases lease automatically!
    const planScript = [
      `import { harness, state, trade } from "@quant/tools";`,
      `await trade.openShort({ type: "MARKET", qty: 0.5, clientOrderId: "tact-1" });`,
      `await state.save({ step: "shorted_65k" });`,
      `await harness.complete({ filled: 0.5, note: "65k short done" }, { notify: true, title: "Plan Complete" });`,
    ].join("\n");
    await writeFile(join(dir, "plans/btc-65k.ts"), planScript);

    const run = await supervisor.startPlan({ accountId: "main", mode: "live", planPath: "btc-65k.ts" });
    expect("runKind" in run && run.runKind).toBe("plan");
    // Wait until plan calls complete() and exits.
    for (let i = 0; i < 60 && supervisor.get(run.runId).status !== "completed"; i++) await Bun.sleep(50);
    const finished = supervisor.get(run.runId);
    expect(finished.status).toBe("completed");
    expect(JSON.parse(finished.completion_summary_json!)).toEqual({ filled: 0.5, note: "65k short done" });
    // Account lock was released automatically!
    expect(supervisor.lease("live", "main")).toBeNull();

    // 2. Crash backoff + maxRestarts circuit breaker (maxRestarts = 2).
    const crashScript = [
      `import { harness } from "@quant/tools";`,
      `harness.onHandover(() => {});`,
      `process.exit(2);`,
    ].join("\n");
    await writeFile(join(dir, "scripts/watchers/crasher.ts"), crashScript);
    const crashRun = await supervisor.start({ mode: "watcher", entryPath: "crasher.ts", persistent: true });
    for (let i = 0; i < 80; i++) {
      supervisor.recover();
      if (supervisor.get(crashRun.runId).status === "failed") break;
      await Bun.sleep(50);
    }
    expect(supervisor.get(crashRun.runId).status).toBe("failed");
    const alerts = bus.replay("sys.alert", 0, bus.watermark);
    expect(alerts.some(a => String(a.payload.title).includes("crashed"))).toBe(true);
    expect(alerts.some(a => String(a.payload.title).includes("breaker tripped"))).toBe(true);

    // 3. Core shutdown creates handover record so running script persists its final Checkpoint!
    const residentScript = [
      `import { harness, state } from "@quant/tools";`,
      `harness.onHandover(async () => { await state.save({ savedOnShutdown: true }); });`,
      `await state.save({ savedOnShutdown: false });`,
      `await new Promise(() => {});`,
    ].join("\n");
    await writeFile(join(dir, "scripts/watchers/resident.ts"), residentScript);
    await supervisor.start({ mode: "watcher", entryPath: "resident.ts", stateName: "resident-ckpt", persistent: true });
    for (let i = 0; i < 60; i++) {
      const ck = checkpoints.read("watcher:resident-ckpt");
      if (ck && (ck.data as { savedOnShutdown?: boolean }).savedOnShutdown === false) break;
      await Bun.sleep(50);
    }
    await supervisor.shutdown();
    const finalCk = checkpoints.read("watcher:resident-ckpt");
    expect(finalCk?.data).toEqual({ savedOnShutdown: true });
  } finally {
    await runtime.stop(true);
    await checkpoints.drain();
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
}, 20_000);

test("shutdown disposition follows the owning intent and current position leg", () => {
  const state: AccountFullState = {
    accountId: "a", mode: "live", walletBalance: 0, availableBalance: 0, unrealizedPnl: 0,
    leverages: {}, reconciling: false, openOrders: [], positions: {
      BTCUSDT: { long: { ...emptyLeg("BTCUSDT", "LONG"), qty: 0.01 }, short: emptyLeg("BTCUSDT", "SHORT") },
    },
  };
  const base = { symbol: "BTCUSDT", positionSide: "LONG", side: "SELL", qty: 0.01, status: "NEW", source: "strategy", updatedAt: 1, createdAt: 1 } as const;
  const stop: OpenOrder = { ...base, kind: "CONDITIONAL", orderType: "STOP_MARKET", algoId: "1" };
  const emptyShort: OpenOrder = { ...stop, positionSide: "SHORT", side: "BUY", algoId: "2" };
  const entry: OpenOrder = { ...stop, side: "BUY", algoId: "3" };
  const limit: OpenOrder = { ...base, kind: "STANDARD", orderType: "LIMIT", exchangeOrderId: "4" };
  const ordinary: OpenOrder = { ...limit, exchangeOrderId: "5" };
  state.openOrders = [stop, emptyShort, entry, limit, ordinary, { ...ordinary, source: "manual", exchangeOrderId: "6" }];
  const owned = [stop, emptyShort, entry, limit, ordinary].map(order => ({
    order, intent: { request_json: JSON.stringify(order === limit ? { protection: "take_profit" } : {}) },
  }));
  expect(planCancel(owned, state)).toEqual([emptyShort, entry, ordinary]);
  expect(planCancel(owned, state, undefined, { cancel: [{ algoId: "1" }], retain: [{ algoId: "3" }] })).toEqual([stop, emptyShort, ordinary]);
  expect(planCancel(owned, state, { policy: "cancel_open", includeConditional: false })).toEqual([limit, ordinary]);
  expect(planCancel(owned, state, { policy: "cancel_open", includeConditional: true })).toHaveLength(5);
  expect(planCancel(owned, state, { policy: "adopt", includeConditional: true })).toEqual([]);
});

test("TRADIFI_PERPETUAL (NVDAUSDT) and One-Way Mode positions, risk checks, and protective shutdown", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  try {
    const bus = new EventBus(db);
    const nvdaRules: ExchangeSymbolInfo = {
      symbol: "NVDAUSDT",
      status: "TRADING",
      contractType: "TRADIFI_PERPETUAL",
      baseAsset: "NVDA",
      quoteAsset: "USDT",
      marginAsset: "USDT",
      filters: [
        { filterType: "LOT_SIZE", minQty: "0.01", maxQty: "30000", stepSize: "0.01" },
        { filterType: "MARKET_LOT_SIZE", minQty: "0.01", maxQty: "3000", stepSize: "0.01" },
        { filterType: "PRICE_FILTER", minPrice: "0.01", maxPrice: "20000", tickSize: "0.01" },
        { filterType: "MIN_NOTIONAL", notional: "5" },
        { filterType: "PERCENT_PRICE", multiplierUp: "1.03", multiplierDown: "0.97" },
      ],
    };

    const oneWayAccount = mockAccount("live", "nvda-main", {
      config: {
        allowedSymbols: ["NVDAUSDT"],
        marginType: "CROSSED",
        positionMode: "auto",
        initialLeverage: 10,
        risk: { maxLeverage: 20, maxOrdersPerMin: 30 },
        labels: ["live", "nvda"],
      },
      rules: async () => nvdaRules,
      mark: () => ({ price: 148.75, ts: Date.now() }),
    });
    const baseView = oneWayAccount.view();
    const liveView: AccountFullState = {
      ...baseView,
      positionMode: "oneway",
      leverages: { NVDAUSDT: 10 },
      positions: {
        NVDAUSDT: {
          long: { ...emptyLeg("NVDAUSDT", "LONG", 10), qty: 35, entryPrice: 148.8, markPrice: 148.75 },
          short: emptyLeg("NVDAUSDT", "SHORT", 10),
        },
      },
    };
    oneWayAccount.view = () => liveView;

    const accounts = new Map([[accountKey("live", "nvda-main"), oneWayAccount]]);
    const orders = new Orders(bus, accounts, 30_000);

    // Opening opposite side (short) while holding long in one-way mode must be rejected cleanly.
    await expect(
      orders.submit(
        "live",
        "nvda-main",
        normalizeOrder({ action: "openShort", params: { symbol: "NVDAUSDT", type: "MARKET", qty: 1, clientOrderId: "opp-short" } }, "NVDAUSDT"),
        { source: "manual" },
      ),
    ).rejects.toThrow("one-way mode");

    // Adding to existing long on TRADIFI_PERPETUAL succeeds.
    const added = await orders.submit(
      "live",
      "nvda-main",
      normalizeOrder({ action: "openLong", params: { symbol: "NVDAUSDT", type: "MARKET", qty: 1, clientOrderId: "add-long" } }, "NVDAUSDT"),
      { source: "manual" },
    );
    expect(added.status).toBe("accepted");

    // Closing closePosition TP on TRADIFI_PERPETUAL succeeds.
    const tp = await orders.submit(
      "live",
      "nvda-main",
      normalizeOrder({
        action: "closeLong",
        params: { symbol: "NVDAUSDT", type: "TAKE_PROFIT_MARKET", triggerPrice: 152.3, closePosition: true, priceProtect: true, clientOrderId: "tp-nvda" },
      }, "NVDAUSDT"),
      { source: "manual" },
    );
    expect(tp.status).toBe("accepted");

    // BinanceAccount maps positionSide=BOTH signed positionAmt > 0 to long leg and < 0 to short leg.
    const cfg = {
      dataDir: dir, secretsDir: dir, defaultSymbol: "NVDAUSDT", symbols: ["NVDAUSDT"],
      binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1800, publicRestCacheTtlMs: {} },
      liveAccounts: {}, shadowAccounts: {}, shadowMarketSource: "testnet" as const, im: {},
      t3: { enabled: false, dedupCooldownSec: 300, dailyMaxTasks: 50, maxPerRunPerHour: 10 }, watchdog: {},
    } as HarnessConfig;
    const market = new PublicMarket(cfg, bus, { mainnet: new WeightBucket(1800), testnet: new WeightBucket(1800) });
    const binanceAcct = new BinanceAccount("live", "nvda-ow", oneWayAccount.config, cfg.binance, { apiKey: "k", apiSecret: "s" }, new WeightBucket(1800), market, orders);
    binanceAcct.handlePrivateFrame({
      e: "ACCOUNT_UPDATE", T: 1000,
      a: {
        B: [{ a: "USDT", wb: "554.20", cw: "554.20" }],
        P: [{ s: "NVDAUSDT", ps: "BOTH", pa: "35.00", ep: "148.80", up: "-1.50", leverage: "10" }],
      },
    });
    expect(binanceAcct.view().positions.NVDAUSDT.long.qty).toBe(35);
    expect(binanceAcct.view().positions.NVDAUSDT.short.qty).toBe(0);

    binanceAcct.handlePrivateFrame({
      e: "ACCOUNT_UPDATE", T: 2000,
      a: {
        B: [{ a: "USDT", wb: "560.00", cw: "560.00" }],
        P: [{ s: "NVDAUSDT", ps: "BOTH", pa: "-12.50", ep: "150.00", up: "4.25", leverage: "10" }],
      },
    });
    expect(binanceAcct.view().positions.NVDAUSDT.long.qty).toBe(0);
    expect(binanceAcct.view().positions.NVDAUSDT.short.qty).toBe(12.5);

    // One-way BOTH protective conditional order is preserved by planCancel while long leg is open.
    const bothTp: OpenOrder = {
      kind: "CONDITIONAL", symbol: "NVDAUSDT", side: "SELL", positionSide: "BOTH", orderType: "TAKE_PROFIT_MARKET",
      status: "NEW", qty: 0, closePosition: true, reduceOnly: true, algoId: "tp-both", source: "strategy", createdAt: 1, updatedAt: 1,
    };
    const keepRes = planCancel(
      [{ order: bothTp, intent: { request_json: JSON.stringify({ action: "closeLong", side: "SELL", positionSide: "LONG", kind: "CONDITIONAL", closePosition: true }) } }],
      liveView,
    );
    expect(keepRes).toEqual([]);
    market.close();
  } finally {
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("buildManagedScript runs validation out-of-process without blocking the event loop", async () => {
  const dir = await workspace();
  try {
    const planScript = [
      `import { harness, trade } from "@quant/tools";`,
      `harness.onHandover(() => {});`,
      `await trade.openShort({ type: "MARKET", qty: 1, clientOrderId: "nonblock-1" });`,
      `await harness.complete({ ok: true });`,
    ].join("\n");
    await writeFile(join(dir, "plans/nonblock.ts"), planScript);

    let maxLag = 0;
    let ticks = 0;
    let expected = performance.now() + 25;
    const timer = setInterval(() => {
      const now = performance.now();
      maxLag = Math.max(maxLag, now - expected);
      expected = now + 25;
      ticks++;
    }, 25);
    try {
      const artifact = await buildManagedScript(dir, "plans/nonblock.ts", "plan");
      expect(artifact.planName).toBe("nonblock.ts");
      expect(artifact.codeHash).toMatch(/^[a-f0-9]{64}$/);
    } finally {
      clearInterval(timer);
    }
    expect(ticks).toBeGreaterThanOrEqual(2);
    expect(maxLag).toBeLessThan(200);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}, 20_000);

test("PublicMarket.configure observes only configured primary symbols on mainnet and testnet", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  try {
    const bus = new EventBus(db);
    const cfg = {
      dataDir: dir, secretsDir: dir, defaultSymbol: "SOLUSDT", symbols: ["SOLUSDT"],
      binance: {
        mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://127.0.0.1:1",
        testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://127.0.0.1:2",
        ipWeightLimitPerMin: 1800, publicRestCacheTtlMs: {},
      },
      liveAccounts: {
        main: { allowedSymbols: ["SOLUSDT"], marginType: "CROSSED", positionMode: "auto", initialLeverage: 10, risk: { maxLeverage: 20, maxOrdersPerMin: 30 }, labels: [] },
      },
      shadowAccounts: {
        demo: { allowedSymbols: ["SOLUSDT", "BTCUSDT", "ETHUSDT"], marginType: "CROSSED", positionMode: "auto", initialLeverage: 10, risk: { maxLeverage: 10, maxOrdersPerMin: 30 }, labels: [] },
      },
      shadowMarketSource: "testnet" as const,
      im: {},
      t3: { enabled: false, dedupCooldownSec: 300, dailyMaxTasks: 50, maxPerRunPerHour: 10 },
      watchdog: {},
    } as HarnessConfig;
    const market = new PublicMarket(cfg, bus, { mainnet: new WeightBucket(1800), testnet: new WeightBucket(1800) });
    try {
      market.configure(cfg);
      const h = market.health();
      expect(Object.keys(h.freshness.mainnet)).toEqual(["SOLUSDT"]);
      expect(Object.keys(h.freshness.testnet)).toEqual(["SOLUSDT"]);

      // When shadowMarketSource is mainnet, testnet observes 0 full streams.
      market.configure({ ...cfg, shadowMarketSource: "mainnet" });
      expect(Object.keys(market.health().freshness.testnet)).toEqual([]);
    } finally {
      market.close();
    }
  } finally {
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("Supervisor lifecycle transitions emit online, replacement, stop, and default completion notices via CoreNotifier", async () => {
  const dir = await workspace();
  const db = openDb(join(dir, "state/core.db"), schema);
  const bus = new EventBus(db);
  const acct = mockAccount("live", "main");
  const orders = new Orders(bus, new Map([[accountKey("live", "main"), acct]]), 30_000);
  const checkpoints = new Checkpoints(dir, bus);
  const cfg = {
    dataDir: dir, secretsDir: dir, defaultSymbol: "BTCUSDT", symbols: ["BTCUSDT"],
    liveAccounts: { main: acct.config }, shadowAccounts: {}, shadowMarketSource: "testnet",
    binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1000, publicRestCacheTtlMs: {} },
    im: {}, t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 }, watchdog: {},
  } as HarnessConfig;
  const delivered: Array<{ title: string; summary?: string; fields?: Array<{ label: string; value: string }> }> = [];
  const notifier = new CoreNotifier(db, { telegram: undefined, feishu: undefined }, {
    feishu: async note => { delivered.push({ title: note.title, summary: note.summary, fields: note.fields }); },
  });
  const unsub = bus.subscribe(ev => notifier.observe(ev));
  const supervisor = new Supervisor(cfg, bus, orders, checkpoints);
  const t3 = new T3WebhookDispatcher(db, cfg);
  const markets: Markets = { snapshot: () => ({ symbol: "BTCUSDT" }), rest: async () => [], health: () => ({ freshness: {} }) };
  const runtime = await startRuntime(supervisor, markets, t3);

  const waitStatus = async (runId: string, status: ReturnType<Supervisor["get"]>["status"]) => {
    for (let i = 0; i < 80 && supervisor.get(runId).status !== status; i++) await Bun.sleep(50);
    expect(supervisor.get(runId).status).toBe(status);
  };
  const drainNotices = async () => {
    while (await notifier.dispatchOne("feishu", Date.now() + 1000)) {}
  };

  try {
    const resident = `import { harness } from "@quant/tools";\nharness.onHandover(() => {});\nawait new Promise(() => {});\n`;
    await writeFile(join(dir, "plans/plan-a.ts"), resident);
    await writeFile(join(dir, "plans/plan-b.ts"), resident);
    await writeFile(join(dir, "plans/plan-done.ts"), [
      `import { harness } from "@quant/tools";`,
      `await harness.complete({ note: "auto notify complete" });`,
    ].join("\n"));

    // 1. Start plan-a -> active -> 战术计划已上线
    const runA = await supervisor.startPlan({ accountId: "main", mode: "live", planPath: "plan-a.ts" }, { actor: "trader", reason: "首次上线" });
    await waitStatus(runA.runId, "active");
    await drainNotices();
    expect(delivered).toHaveLength(1);
    expect(delivered[0].title).toBe("战术计划已上线");
    expect(delivered[0].summary).toContain("plan-a.ts");
    expect(delivered[0].fields).toEqual(expect.arrayContaining([
      { label: "操作人", value: "trader" },
      { label: "备注", value: "首次上线", inline: false },
    ]));

    // 2. Replace plan-a with plan-b -> 战术计划已下线 + 战术计划已上线
    delivered.length = 0;
    const runB = await supervisor.startPlan({ accountId: "main", mode: "live", planPath: "plan-b.ts" }, { actor: "trader", reason: "换版" });
    await waitStatus(runB.runId, "active");
    await drainNotices();
    expect(delivered.map(n => n.title)).toEqual(["战术计划已下线", "战术计划已上线"]);
    expect(delivered[0].summary).toContain("plan-b.ts 替换下线");
    expect(delivered[1].summary).toContain("替换 plan-a.ts");

    // 3. Stop plan-b -> 战术计划已下线
    delivered.length = 0;
    await supervisor.stop(runB.runId, undefined, false, { actor: "trader", reason: "手动下线" });
    await waitStatus(runB.runId, "stopped");
    await drainNotices();
    expect(delivered).toHaveLength(1);
    expect(delivered[0].title).toBe("战术计划已下线");
    expect(delivered[0].fields).toEqual(expect.arrayContaining([
      { label: "操作人", value: "trader" },
      { label: "备注", value: "手动下线", inline: false },
    ]));

    // 4. One-shot plan calling harness.complete() without explicit { notify: true } -> online + completed
    delivered.length = 0;
    const runDone = await supervisor.startPlan({ accountId: "main", mode: "live", planPath: "plan-done.ts" });
    await waitStatus(runDone.runId, "completed");
    await drainNotices();
    expect(delivered.map(n => n.title)).toEqual(["战术计划已上线", "战术计划已完成"]);
    expect(delivered[1].summary).toBe("auto notify complete");
  } finally {
    unsub();
    await supervisor.shutdown();
    await runtime.stop(true);
    await checkpoints.drain();
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
}, 20_000);
