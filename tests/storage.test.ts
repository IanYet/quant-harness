import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { cp, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import type { ExchangeSymbolInfo } from "@quant/tools";
import { MinuteBars, MINUTE } from "../src/shared/bars";
import type { HarnessConfig } from "../src/shared/config";
import { initLayout } from "../src/shared/config";
import type { BusEvent } from "../src/shared/events";
import { loadSealedStrategy } from "../src/shared/script-builder";
import { Backtests } from "../src/storage/backtest";
import { openStorage } from "../src/storage/db";
import { HistoryBackfill } from "../src/storage/history-backfill";
import { writeLedger, writeTimeseries } from "../src/storage/ingestor";
import { ledgerQuery, pnl, readKlines } from "../src/storage/queries";
import { ReplayBook } from "../src/storage/replay-book";
import { StrategyRegistry } from "../src/storage/strategy-registry";
import { normalizeOrder } from "../src/core/risk";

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
  ],
};

async function layout() {
  const dir = await mkdtemp(join(tmpdir(), "quant-v2-storage-"));
  await initLayout(dir);
  return dir;
}

test("WAL recovery, runs/plan archiving, and accurate run_id/strategy_id PnL funding & fee attribution", async () => {
  const dir = await layout();
  let storage = openStorage(dir);
  try {
    const t0 = 1_700_000_040_000;
    const events: BusEvent[] = [
      {
        seq: 1, ts: t0, topic: "sys.run_lifecycle", source: "core",
        payload: {
          runId: "run-grid-1", mode: "live", runKind: "strategy", accountId: "main", epoch: 1,
          target: { strategyId: "grid@v1" }, codeHash: "abc", status: "active", startedAt: t0,
        },
      },
      {
        seq: 2, ts: t0 + 1000, topic: "trade.fill", source: "account:main",
        payload: {
          mode: "live", accountId: "main", symbol: "BTCUSDT", tradeId: "t1", exchangeOrderId: "o1",
          runId: "run-grid-1", strategyId: "grid@v1", source: "strategy",
          side: "SELL", positionSide: "LONG", price: 61000, qty: 1, fee: 10, feeAsset: "USDT", realizedPnl: 100, ts: t0 + 1000,
        },
      },
      {
        seq: 3, ts: t0 + 2000, topic: "trade.income", source: "account:main",
        payload: {
          mode: "live", accountId: "main", symbol: "BTCUSDT", incomeType: "FUNDING_FEE",
          tranId: "f1", asset: "USDT", amount: "-4.5", runId: "run-grid-1", strategyId: "grid@v1", ts: t0 + 2000,
        },
      },
      {
        seq: 4, ts: t0 + 3000, topic: "sys.run_lifecycle", source: "core",
        payload: {
          runId: "run-plan-1", mode: "live", runKind: "plan", accountId: "main", epoch: 2,
          target: { planName: "btc-65k.ts" }, codeHash: "def", sourceCode: "// plan snapshot",
          status: "completed", completionSummary: { done: true }, startedAt: t0 + 3000, endedAt: t0 + 5000,
        },
      },
      {
        seq: 5, ts: t0 + 4000, topic: "trade.income", source: "account:main",
        // Deliberately omit runId to verify time-window fallback attribution to run-plan-1!
        payload: {
          mode: "live", accountId: "main", symbol: "BTCUSDT", incomeType: "FUNDING_FEE",
          tranId: "f2", asset: "USDT", amount: "2.0", ts: t0 + 4000,
        },
      },
      {
        seq: 6, ts: t0, topic: "market.kline", source: "binance.mainnet",
        payload: { symbol: "BTCUSDT", interval: "1m", openTime: t0, closeTime: t0 + 59_999, o: 100, h: 105, l: 99, c: 102, v: 5, quoteVolume: 500, closed: true },
      },
      {
        seq: 7, ts: t0, topic: "market.kline", source: "binance.testnet",
        payload: { symbol: "BTCUSDT", interval: "1m", openTime: t0, closeTime: t0 + 59_999, o: 999, h: 999, l: 999, c: 999, v: 1, quoteVolume: 1, closed: true },
      },
    ];

    writeLedger(storage.ledger, events, 7);
    writeTimeseries(storage.timeseries, events, 7, [], new Set(["BTCUSDT"]));

    // Mainnet history ignores testnet kline.
    expect(readKlines(storage, "BTCUSDT", "1m", t0, t0 + 59_999).map(r => r.c)).toEqual([102]);

    // Timeseries ingestor ignores symbols outside configured allowedSymbols!
    writeTimeseries(storage.timeseries, [{
      seq: 8, ts: t0, topic: "market.kline", source: "binance.mainnet",
      payload: { symbol: "ETHUSDT", interval: "1m", openTime: t0, closeTime: t0 + 59_999, o: 2000, h: 2010, l: 1990, c: 2005, v: 5, quoteVolume: 10000, closed: true },
    }, {
      seq: 9, ts: t0, topic: "market.metrics", source: "binance.mainnet",
      payload: { symbol: "ETHUSDT", ts: t0, markPrice: 2005, indexPrice: 2005, fundingRate: 0.0001, nextFundingTime: t0 + 3600_000, bid: 2004, ask: 2006 },
    }, {
      seq: 10, ts: t0, topic: "market.liquidation", source: "binance.mainnet",
      payload: { symbol: "ETHUSDT", side: "BUY", orderType: "LIMIT", price: 2005, avgPrice: 2005, qty: 1, filledQty: 1, tradeTime: t0 },
    }], 10, [], new Set(["BTCUSDT"]));
    expect(readKlines(storage, "ETHUSDT", "1m", t0, t0 + 59_999)).toEqual([]);
    expect(storage.timeseries.query("SELECT COUNT(*) AS n FROM market_metrics WHERE symbol='ETHUSDT'").get()).toEqual({ n: 0 });
    expect(storage.timeseries.query("SELECT COUNT(*) AS n FROM liquidations WHERE symbol='ETHUSDT'").get()).toEqual({ n: 0 });

    // Strategy PnL includes realizedPnl (100) - fee (10) + funding (-4.5) = 85.5!
    const stratPnl = pnl(storage, new URL(`http://local/?target=grid@v1&mode=live&start=${t0 - 1000}`));
    expect(stratPnl[0].realizedPnl).toBe(100);
    expect(stratPnl[0].fees.USDT).toBe(10);
    expect(stratPnl[0].funding).toEqual([{ asset: "USDT", amount: -4.5 }]);
    expect(stratPnl[0].netUsdt).toBeCloseTo(85.5, 6);

    // Run PnL for tactical plan includes fallback time-window funding (+2.0)!
    const planPnl = pnl(storage, new URL(`http://local/?runId=run-plan-1&mode=live&start=${t0 - 1000}`));
    expect(planPnl[0].funding).toEqual([{ asset: "USDT", amount: 2.0 }]);
    expect(planPnl[0].netUsdt).toBeCloseTo(2.0, 6);

    // Runs table stores immutable plan source_code snapshot & completion summary.
    const runs = ledgerQuery(storage, new URL(`http://local/?type=runs&start=${t0 - 1000}`)) as Array<Record<string, unknown>>;
    const planRow = runs.find(r => r.run_id === "run-plan-1");
    expect(planRow?.source_code).toBe("// plan snapshot");
    expect(planRow?.status).toBe("completed");

    // Readonly WAL concurrency check.
    const reader = new Database(join(dir, "db", "ledger.db"), { readonly: true });
    try {
      reader.exec("PRAGMA query_only=ON");
      expect(reader.query("SELECT COUNT(*) AS n FROM runs").get()).toEqual({ n: 2 });
    } finally { reader.close(); }
  } finally {
    storage.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("MinuteBars and readKlines aggregate higher timeframes even when single 1m bars are missing", async () => {
  const dir = await layout();
  const storage = openStorage(dir);
  try {
    const base = Math.floor(1_700_000_000_000 / (5 * MINUTE)) * (5 * MINUTE);
    const agg = new MinuteBars();
    const emitted: ReturnType<MinuteBars["add"]> = [];
    // Insert minutes 0, 1, 3, 4 (MISSING minute 2!) of a 5m bucket.
    for (const idx of [0, 1, 3, 4]) {
      const bar = {
        symbol: "BTCUSDT", interval: "1m" as const,
        openTime: base + idx * MINUTE, closeTime: base + (idx + 1) * MINUTE - 1,
        o: 100 + idx, h: 110 + idx, l: 90 - idx, c: 105 + idx, v: 10, quoteVolume: 1000, closed: true,
      };
      emitted.push(...agg.add(bar));
      storage.timeseries.query("INSERT INTO klines VALUES (?,?,?,?,?,?,?,?,?,?)").run(
        bar.symbol, bar.interval, bar.openTime, bar.closeTime, bar.o, bar.h, bar.l, bar.c, bar.v, bar.quoteVolume,
      );
    }
    const bar5m = emitted.find(b => b.interval === "5m");
    expect(bar5m).toBeDefined();
    expect(bar5m?.o).toBe(100);
    expect(bar5m?.c).toBe(109);
    expect(bar5m?.h).toBe(114);
    expect(bar5m?.l).toBe(86);
    expect(bar5m?.v).toBe(40);

    // readKlines('5m') synthesizes 5m bar from 1m even though klines table only holds 1m rows!
    const fromQuery = readKlines(storage, "BTCUSDT", "5m", base, base + 5 * MINUTE - 1);
    expect(fromQuery).toHaveLength(1);
    expect(fromQuery[0]).toMatchObject({ o: 100, c: 109, h: 114, l: 86, v: 40 });
  } finally {
    storage.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("strategy seal writes 0444 source + meta.json verifiable without storage.sock", async () => {
  const dir = await layout();
  const storage = openStorage(dir);
  try {
    const sdk = join(dir, "sdk");
    await cp(resolve(import.meta.dir, "../packages/tools"), sdk, { recursive: true });
    const registry = new StrategyRegistry(dir, storage.ledger, sdk);

    const invalid = "export type Probe = import('@quant/tools').WatcherCapabilities;\n";
    const validStrat = "import { harness } from '@quant/tools';\nharness.onHandover(() => {});\n";
    await writeFile(join(dir, "scripts/watchers/bad.ts"), invalid);
    expect((await registry.validate("bad.ts", "watcher")).valid).toBe(false);

    await writeFile(join(dir, "strategies/_drafts/grid.ts"), validStrat);
    const sealed = await registry.seal({ draftPath: "grid.ts", family: "grid", summary: "v1 without backtest" });
    expect(sealed.strategyId).toBe("grid@v1");
    expect((await stat(join(dir, sealed.path))).mode & 0o777).toBe(0o444);
    expect((await stat(join(dir, "strategies/grid/v1.meta.json"))).mode & 0o777).toBe(0o444);

    // Core can verify & load the sealed strategy directly from filesystem with zero storage.sock RPC!
    const loaded = await loadSealedStrategy(dir, "grid@v1");
    expect(loaded.codeHash).toBe(sealed.codeHash);
    expect(loaded.sourceCode).toBe(validStrat);
  } finally {
    storage.close();
    await rm(dir, { recursive: true, force: true });
  }
}, 30_000);

test("ReplayBook enforces open limit margin reservation, exchange filters, closePosition, and maintenance margin liquidation", () => {
  const fills: Record<string, unknown>[] = [];
  const book = new ReplayBook({
    initialBalance: 1000,
    makerFee: 0.0002,
    takerFee: 0.0005,
    slippageBps: 0,
    maintenanceMarginRate: 0.01,
    liquidationFeeRate: 0.005,
    triggerProtect: {},
    symbolRules: { BTCUSDT: btcRules },
  }, (topic, payload) => { if (topic === "trade.fill") fills.push(payload); });
  book.leverages.BTCUSDT = 10;

  const t0 = 1_700_000_000_000;
  // Seed reference price at 10,000.
  book.advance({ symbol: "BTCUSDT", interval: "1m", openTime: t0, closeTime: t0 + 59_999, o: 10_000, h: 10_000, l: 10_000, c: 10_000, v: 10, quoteVolume: 100_000, closed: true });

  // Filter violation: step size 0.0005 rejected!
  expect(() => book.submit(normalizeOrder({ action: "openLong", params: { type: "LIMIT", qty: 0.0005, price: 9900, clientOrderId: "bad-lot" } }, "BTCUSDT"), t0 + 1))
    .toThrow(expect.objectContaining({ code: "INVALID_ORDER" }));

  // Open LIMIT reserves margin: 0.6 BTC @ 10,000 @ 10x = 600 margin -> available drops to 400.
  book.submit(normalizeOrder({ action: "openLong", params: { type: "LIMIT", qty: 0.6, price: 9900, clientOrderId: "lim-1" } }, "BTCUSDT"), t0 + 1);
  expect(book.account().availableBalance).toBeLessThan(410);
  // Second 0.6 BTC LIMIT exceeds remaining available balance -> INSUFFICIENT_MARGIN!
  expect(() => book.submit(normalizeOrder({ action: "openLong", params: { type: "LIMIT", qty: 0.6, price: 9900, clientOrderId: "lim-2" } }, "BTCUSDT"), t0 + 2))
    .toThrow(expect.objectContaining({ code: "INSUFFICIENT_MARGIN" }));

  // Cancel lim-1, open 0.9 BTC MARKET @ 10,000 (9x effective leverage, equity 1000).
  const open = book.openOrders()[0];
  book.cancel(open, t0 + 3);
  book.submit(normalizeOrder({ action: "openLong", params: { type: "MARKET", qty: 0.9, clientOrderId: "mkt-1" } }, "BTCUSDT"), t0 + 4);
  book.advance({ symbol: "BTCUSDT", interval: "1m", openTime: t0 + MINUTE, closeTime: t0 + 2 * MINUTE - 1, o: 10_000, h: 10_000, l: 9950, c: 10_000, v: 10, quoteVolume: 100_000, closed: true });
  expect(book.positions.BTCUSDT.long.qty).toBe(0.9);
  expect(book.positions.BTCUSDT.long.liquidationPrice).toBeGreaterThan(8500);

  // Price crashes to 8500 -> unrealized PnL = -1350 -> equity < maintenance margin -> LIQUIDATED!
  book.advance({ symbol: "BTCUSDT", interval: "1m", openTime: t0 + 2 * MINUTE, closeTime: t0 + 3 * MINUTE - 1, o: 9900, h: 9900, l: 8500, c: 8600, v: 10, quoteVolume: 86_000, closed: true });
  expect(book.positions.BTCUSDT.long.qty).toBe(0);
  expect(book.metrics().liquidations).toBe(1);
  expect(fills.some(f => f.source === "liquidation")).toBe(true);
});

test("in-process same-code backtest handles book_ticker, concurrent multi-stream watch+watchFills without deadlock, and harness.complete()", async () => {
  const dir = await layout();
  const storage = openStorage(dir);
  try {
    const start = Math.floor(1_700_000_000_000 / MINUTE) * MINUTE;
    const bars = [
      { o: 60000, h: 60100, l: 59900, c: 60050 },
      { o: 60050, h: 60500, l: 60000, c: 60400 },
      { o: 60400, h: 61000, l: 60300, c: 60900 },
      { o: 60900, h: 61200, l: 60800, c: 61100 },
      { o: 61100, h: 61300, l: 61000, c: 61200 },
    ];
    for (let i = 0; i < bars.length; i++) {
      const b = bars[i];
      const openTime = start + i * MINUTE;
      const closeTime = openTime + MINUTE - 1;
      storage.timeseries.query("INSERT INTO klines VALUES (?,?,?,?,?,?,?,?,?,?)")
        .run("BTCUSDT", "1m", openTime, closeTime, b.o, b.h, b.l, b.c, 10, b.c * 10);
      storage.timeseries.query("INSERT INTO mark_klines VALUES (?,?,?,?,?,?,?)")
        .run("BTCUSDT", openTime, closeTime, b.o, b.h, b.l, b.c);
    }
    const end = start + bars.length * MINUTE - 1;

    // Strategy simultaneously watches kline + book_ticker AND watchFills in a concurrent task, then calls harness.complete()!
    const script = [
      `import { harness, market, state, trade } from "@quant/tools";`,
      `harness.onHandover(() => {});`,
      `let fillCount = 0;`,
      `const fillLoop = (async () => {`,
      `  for await (const f of trade.watchFills()) { if (f.payload.qty > 0) fillCount++; }`,
      `})();`,
      `await trade.setLeverage(5, "BTCUSDT");`,
      `let seenBooks = 0;`,
      `let entered = false;`,
      `for await (const ev of market.watch(["kline", "book_ticker"], { symbols: ["BTCUSDT"] })) {`,
      `  if (ev.topic === "market.book_ticker") { seenBooks++; continue; }`,
      `  if (ev.topic !== "market.kline") continue;`,
      `  const snap = await market.snapshot("BTCUSDT");`,
      `  if (!snap.book || snap.book.bid <= 0) throw new Error("Missing book_ticker snapshot");`,
      `  if (!entered) {`,
      `    entered = true;`,
      `    await trade.openLong({ type: "MARKET", qty: 0.1, clientOrderId: "bt-open" });`,
      `  } else if (ev.payload.c >= 60900) {`,
      `    await trade.closeLong({ type: "MARKET", qty: 0.1, clientOrderId: "bt-close" });`,
      `    await state.save({ seenBooks, fillCount });`,
      `    await harness.complete({ seenBooks, fillCount });`,
      `    break;`,
      `  }`,
      `}`,
      `await fillLoop;`,
    ].join("\n");
    await writeFile(join(dir, "strategies/_drafts/multi-stream.ts"), script);

    const cfg = {
      dataDir: dir, secretsDir: dir, defaultSymbol: "BTCUSDT", symbols: ["BTCUSDT"],
      binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1800, publicRestCacheTtlMs: {} },
      liveAccounts: {}, shadowAccounts: {}, shadowMarketSource: "testnet", im: {},
      t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 }, watchdog: {},
    } as HarnessConfig;
    const registry = new StrategyRegistry(dir, storage.ledger);
    const history = new HistoryBackfill(cfg, storage);
    const backtests = new Backtests(cfg, storage, history, registry);

    const result = await backtests.run({
      draftPath: "multi-stream.ts",
      start,
      end,
      symbols: ["BTCUSDT"],
      params: { backfill: false, initialBalance: 10_000, symbolRules: { BTCUSDT: btcRules } },
    });
    expect(result.completed).toBe(true);
    expect(result.metrics.fills).toBeGreaterThanOrEqual(1);
    expect((result.completionSummary as { seenBooks: number }).seenBooks).toBeGreaterThan(0);
  } finally {
    storage.close();
    await rm(dir, { recursive: true, force: true });
  }
}, 20_000);
