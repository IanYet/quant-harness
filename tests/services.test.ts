import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { HarnessConfig } from "../src/shared/config";
import { initLayout } from "../src/shared/config";
import { openDb } from "../src/shared/db";
import type { Notice } from "../src/shared/im";
import { buildFeishuCard, formatTelegramHtml } from "../src/shared/im";
import schema from "../src/core/core.sql" with { type: "text" };
import { buildEventNotice, CoreNotifier } from "../src/core/notify";
import { signWebhookBody, T3WebhookDispatcher } from "../src/core/t3-webhook";
import { EmergencyCancel, emergencyPaths } from "../src/watchdog/emergency-cancel";
import { checkCore } from "../src/watchdog/probes";

test("CoreNotifier enforces critical > warn > info priority ordering and dedupKey cooldown", async () => {
  const db = openDb(":memory:", schema);
  try {
    const delivered: Notice[] = [];
    const notifier = new CoreNotifier(db, { telegram: undefined, feishu: undefined }, {
      feishu: async note => { delivered.push(note); },
    });

    const base = Date.now();
    // Enqueue info first, then warn, then duplicate info, then critical!
    notifier.enqueue({ level: "info", title: "Info 1", body: "a", dedupKey: "info-k", cooldownSec: 60 }, base);
    notifier.enqueue({ level: "info", title: "Info 1", body: "a", dedupKey: "info-k", cooldownSec: 60 }, base + 100);
    notifier.enqueue({ level: "warn", title: "Warn 1", body: "b", dedupKey: "warn-k", cooldownSec: 60 }, base + 200);
    notifier.enqueue({ level: "critical", title: "Crit 1", body: "c", dedupKey: "crit-k", cooldownSec: 60 }, base + 300);

    // Dispatch all 3 due items — MUST deliver strictly in critical -> warn -> info order!
    while (await notifier.dispatchOne("feishu", base + 500)) {}
    expect(delivered.map(n => n.title)).toEqual(["Crit 1", "Warn 1", "Info 1"]);
    // Duplicate info within cooldown coalesced into count=2!
    expect(delivered[2].count).toBe(2);

    // Historical or stale fills/algo orders must never spam IM channels, while fresh fills do notify.
    delivered.length = 0;
    const now = Date.now();
    notifier.observe({ seq: 1, ts: now, topic: "trade.fill", source: "account:main", payload: { accountId: "main", symbol: "NVDAUSDT", tradeId: "h1", historical: true } });
    notifier.observe({ seq: 2, ts: now - 10 * 60_000, topic: "trade.fill", source: "account:main", payload: { accountId: "main", symbol: "NVDAUSDT", tradeId: "s1" } });
    notifier.observe({ seq: 3, ts: now, topic: "trade.fill", source: "account:main", payload: { accountId: "main", symbol: "NVDAUSDT", tradeId: "live1" } });
    while (await notifier.dispatchOne("feishu", now + 1000)) {}
    expect(delivered).toHaveLength(1);
    expect(delivered[0].body).toContain("live1");
  } finally {
    db.close();
  }
});

test("T3WebhookDispatcher signs body with HMAC-SHA256 and enforces cooldown, hourly and daily caps", async () => {
  const db = openDb(":memory:", schema);
  try {
    const received: Array<{ url: string; headers: Headers; body: string }> = [];
    const mockFetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      received.push({
        url: String(input),
        headers: new Headers(init?.headers),
        body: String(init?.body ?? ""),
      });
      return new Response(JSON.stringify({ ok: true }), { status: 202 });
    }) as unknown as typeof fetch;

    const dispatcher = new T3WebhookDispatcher(
      db,
      { secretsDir: "/unused", t3: { enabled: true, dedupCooldownSec: 300, dailyMaxTasks: 3, maxPerRunPerHour: 2 } },
      {
        secrets: {
          webhookUrl: "https://t3.example.invalid/webhooks/test-2",
          signingSecret: "top-secret-key",
          signatureHeader: "x-quant-signature",
          signaturePrefix: "sha256=",
        },
        fetchImpl: mockFetch,
      },
    );

    const now = Date.now();
    const first = dispatcher.trigger({ prompt: "Check margin", dedupKey: "m1", title: "Margin", sourceScope: "watcher:risk", runId: "r1" }, now);
    expect(first.status).toBe("queued");

    // Same (sourceScope, dedupKey) within cooldown is deduplicated!
    const dup = dispatcher.trigger({ prompt: "Check margin", dedupKey: "m1", sourceScope: "watcher:risk", runId: "r1" }, now + 1000);
    expect(dup.deduplicated).toBe(true);
    expect(dup.taskId).toBe(first.taskId);

    // Second distinct trigger for run r1 succeeds (reaches maxPerRunPerHour = 2).
    const second = dispatcher.trigger({ prompt: "Check funding", dedupKey: "m2", sourceScope: "watcher:risk", runId: "r1" }, now + 2000);
    expect(second.status).toBe("queued");

    // Third trigger for same run r1 hits per-run hourly cap!
    expect(() => dispatcher.trigger({ prompt: "Check more", dedupKey: "m3", sourceScope: "watcher:risk", runId: "r1" }, now + 3000))
      .toThrow(expect.objectContaining({ code: "RATE_LIMITED" }));

    // Different run r2 succeeds (reaches dailyMaxTasks = 3).
    dispatcher.trigger({ prompt: "Other run", dedupKey: "o1", sourceScope: "watcher:other", runId: "r2" }, now + 4000);
    // Fourth overall task today hits dailyMaxTasks = 3!
    expect(() => dispatcher.trigger({ prompt: "Too many", dedupKey: "o2", sourceScope: "watcher:other", runId: "r2" }, now + 5000))
      .toThrow(expect.objectContaining({ code: "RATE_LIMITED" }));

    await dispatcher.drain();
    expect(received).toHaveLength(3);
    const sig = received[0].headers.get("x-quant-signature");
    expect(sig).toBe(signWebhookBody(received[0].body, "top-secret-key", "sha256="));
    expect(received[0].headers.get("x-quant-actor")).toBe("auto");
    expect(received[0].headers.get("x-quant-readonly")).toBe("1");
    expect(JSON.parse(received[0].body)).toMatchObject({ actor: "auto", readonly: true, title: "Margin" });
    expect(dispatcher.get(first.taskId)?.status).toBe("dispatched");
  } finally {
    db.close();
  }
});

test("T3WebhookDispatcher resolves profiles/modelSelection, migrates legacy t3_dispatches, and embeds routing in signed payload", async () => {
  // Simulate an existing pre-migration core.db without profile & model_selection_json columns!
  const legacySql = [
    "CREATE TABLE t3_dispatches (task_id TEXT PRIMARY KEY, run_id TEXT, source_scope TEXT NOT NULL, dedup_key TEXT NOT NULL, prompt TEXT NOT NULL, title TEXT, status TEXT NOT NULL, created_at INTEGER NOT NULL, dispatched_at INTEGER, error TEXT);",
    "CREATE TABLE t3_cooldown (key TEXT PRIMARY KEY, expires INTEGER NOT NULL, task_id TEXT NOT NULL);",
  ].join("\n");
  const db = openDb(":memory:", legacySql);
  try {
    const sentBodies: Array<Record<string, unknown>> = [];
    const mockFetch = (async (_input: RequestInfo | URL, init?: RequestInit) => {
      sentBodies.push(JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>);
      return new Response(JSON.stringify({ ok: true }), { status: 202 });
    }) as unknown as typeof fetch;

    const profiles = {
      "fixture-script-profile": {
        provider: "codex",
        instanceId: "codex",
        model: "gpt-6.2-sol",
        options: [{ id: "reasoningEffort", value: "max" }],
      },
      "fixture-deep-profile": {
        provider: "antigravity",
        instanceId: "antigravity",
        model: "gemini-4-neon",
        options: [{ id: "thought_level", value: "xhigh" }],
      },
    };
    const dispatcher = new T3WebhookDispatcher(
      db,
      {
        secretsDir: "/unused",
        t3: { enabled: true, dedupCooldownSec: 300, dailyMaxTasks: 20, maxPerRunPerHour: 20, defaultProfile: "fixture-deep-profile", profiles },
      },
      {
        secrets: {
          webhookUrl: "https://t3.example.invalid/webhooks/test-3",
          signingSecret: "router-secret",
          signatureHeader: "x-quant-signature",
          signaturePrefix: "sha256=",
        },
        fetchImpl: mockFetch,
      },
    );

    // 1. Unknown profile throws 400 BAD_REQUEST
    expect(() => dispatcher.parseInput({ prompt: "hi", dedupKey: "bad", profile: "nope" }, "cli:u"))
      .toThrow(expect.objectContaining({ status: 400, code: "BAD_REQUEST" }));

    // 2. Fallback to defaultProfile when neither profile nor modelSelection is given
    const pDefault = dispatcher.parseInput({ prompt: "default check", dedupKey: "k-def" }, "cli:u");
    expect(pDefault.profile).toBe("fixture-deep-profile");
    expect(pDefault.modelSelection).toEqual(profiles["fixture-deep-profile"]);
    const rDefault = dispatcher.trigger(pDefault, 1_000_000);
    expect(rDefault.profile).toBe("fixture-deep-profile");
    expect(rDefault.modelSelection).toEqual(profiles["fixture-deep-profile"]);

    // 3. Explicit profile + effort override
    const pProf = dispatcher.parseInput({ prompt: "profile check", dedupKey: "k-prof", profile: "fixture-script-profile", effort: "high" }, "cli:u");
    expect(pProf.profile).toBe("fixture-script-profile");
    expect(pProf.modelSelection).toEqual({
      provider: "codex",
      instanceId: "codex",
      model: "gpt-6.2-sol",
      options: [{ id: "reasoningEffort", value: "high" }],
    });
    const rProf = dispatcher.trigger(pProf, 1_001_000);

    // 4. Explicit full modelSelection overrides profile & defaultProfile
    const pExplicit = dispatcher.parseInput({
      prompt: "explicit check",
      dedupKey: "k-exp",
      profile: "fixture-deep-profile",
      modelSelection: { provider: "codex", model: "gpt-6.2-sol", options: { reasoningEffort: "max" } },
    }, "cli:u");
    expect(pExplicit.profile).toBeUndefined();
    expect(pExplicit.modelSelection).toEqual(profiles["fixture-script-profile"]);
    const rExplicit = dispatcher.trigger(pExplicit, 1_002_000);

    await dispatcher.drain();
    expect(sentBodies).toHaveLength(3);
    expect(sentBodies[0]).toMatchObject({ profile: "fixture-deep-profile", modelSelection: profiles["fixture-deep-profile"] });
    expect(sentBodies[1]).toMatchObject({
      profile: "fixture-script-profile",
      modelSelection: { provider: "codex", instanceId: "codex", model: "gpt-6.2-sol", options: [{ id: "reasoningEffort", value: "high" }] },
    });
    expect(sentBodies[2]).toMatchObject({ profile: null, modelSelection: profiles["fixture-script-profile"] });

    // Status readback preserves profile and modelSelection
    expect(dispatcher.get(rDefault.taskId)).toMatchObject({ status: "dispatched", profile: "fixture-deep-profile", modelSelection: profiles["fixture-deep-profile"] });
    expect(dispatcher.get(rProf.taskId)).toMatchObject({ status: "dispatched", profile: "fixture-script-profile" });
    expect(dispatcher.get(rExplicit.taskId)).toMatchObject({ status: "dispatched", profile: undefined, modelSelection: profiles["fixture-script-profile"] });
    expect(dispatcher.health()).toMatchObject({ defaultProfile: "fixture-deep-profile", profiles: ["fixture-script-profile", "fixture-deep-profile"] });
  } finally {
    db.close();
  }
});

test("watchdog probes symbols/private WS and EmergencyCancel enforces anti-split-brain guard", async () => {
  const dir = await mkdtemp(join(tmpdir(), "quant-wd-test-"));
  await initLayout(dir);
  const db = openDb(":memory:", [
    "CREATE TABLE incidents(key TEXT PRIMARY KEY,message TEXT NOT NULL,next_send INTEGER NOT NULL);",
    "CREATE TABLE emergency_done(key TEXT PRIMARY KEY, ts INTEGER NOT NULL);",
    "CREATE TABLE fallback_outbox(id INTEGER PRIMARY KEY, channel TEXT NOT NULL, note TEXT NOT NULL, due INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);",
  ].join("\n"));

  try {
    const now = Date.now();
    const cfg = {
      dataDir: dir,
      secretsDir: dir,
      defaultSymbol: "BTCUSDT",
      symbols: ["BTCUSDT", "ETHUSDT"],
      binance: { mainnetRest: "https://fapi.binance.com", mainnetWs: "wss://fstream.binance.com", testnetRest: "https://demo-fapi.binance.com", testnetWs: "wss://demo-fstream.binance.com", ipWeightLimitPerMin: 1800, publicRestCacheTtlMs: {} },
      liveAccounts: { main: { allowedSymbols: ["BTCUSDT"], marginType: "CROSSED", positionMode: "auto", initialLeverage: 3, risk: { maxLeverage: 10, maxOrdersPerMin: 30 }, labels: [] } },
      shadowAccounts: {},
      shadowMarketSource: "testnet",
      im: {},
      t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 },
      watchdog: { emergencyCancel: { enabled: true, consecutiveFailures: 2, includeConditional: false } },
    } as HarnessConfig;

    const issues = checkCore({
      ok: true, seq: 100, pendingStorageEvents: 0, eventLoopLagMs: 1,
      accounts: [{ accountId: "main", ready: true, privateWsAt: now - 150_000 }],
      runs: [],
      freshness: {
        mainnet: {
          BTCUSDT: { kline: now, book_ticker: now, mark_price: now },
          ETHUSDT: { kline: now, book_ticker: now - 60_000, mark_price: now },
        },
      },
    }, cfg, now);
    expect(issues.map(i => i.key).sort()).toEqual(["account:main", "market:ETHUSDT:book_ticker"]);
    expect(emergencyPaths(false)).toEqual(["/fapi/v1/allOpenOrders"]);
    expect(emergencyPaths(true)).toEqual(["/fapi/v1/allOpenOrders", "/fapi/v1/algoOpenOrders"]);

    // Anti-split-brain test: core still alive -> MUST withhold emergency cancel!
    let coreAlive = true;
    const canceled: string[] = [];
    const emergency = new EmergencyCancel(db, cfg, {
      checkCoreAlive: async () => coreAlive ? { alive: true, reason: "PID 999 still running" } : { alive: false },
      cancelImpl: async (id, symbol, path) => { canceled.push(`${id}:${symbol}:${path}`); },
    });
    const ac = new AbortController();
    expect(await emergency.inspect(false, ac.signal)).toEqual([]);
    const guarded = await emergency.inspect(false, ac.signal);
    expect(guarded[0].key).toBe("emergency:split-brain");
    expect(canceled).toEqual([]);

    // Once core process is genuinely confirmed dead -> emergency cancel executes!
    coreAlive = false;
    const executed = await emergency.inspect(false, ac.signal);
    expect(executed[0].key).toBe("emergency:main");
    expect(canceled).toEqual(["main:BTCUSDT:/fapi/v1/allOpenOrders"]);
  } finally {
    db.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test("buildEventNotice localizes events into structured Chinese notices and formats Telegram HTML & Feishu cards", () => {
  const now = Date.now();

  // 1. Profitable trade.fill -> green tone, structured Chinese fields
  const fill = buildEventNotice({
    seq: 1,
    ts: now,
    topic: "trade.fill",
    source: "account:fixture-account",
    payload: {
      mode: "live",
      accountId: "fixture-account",
      symbol: "EXAMPLEUSDT",
      side: "SELL",
      positionSide: "LONG",
      qty: 4,
      price: 125,
      fee: 0.25,
      feeAsset: "USDT",
      realizedPnl: 12.5,
      source: "manual",
      tradeId: "fixture-trade-1",
      exchangeOrderId: "fixture-order-1",
    },
  });
  expect(fill).not.toBeNull();
  expect(fill!.title).toBe("成交通知 · EXAMPLEUSDT");
  expect(fill!.tone).toBe("green");
  expect(fill!.summary).toBe("卖出平多 4 @ 125");
  expect(fill!.fields?.some(f => f.label === "已实现盈亏" && f.value === "+12.50 USDT")).toBe(true);

  const tgHtml = formatTelegramHtml({ ...fill!, count: 2 });
  expect(tgHtml).toContain("🟢 <b>成交通知 · EXAMPLEUSDT</b>");
  expect(tgHtml).toContain("<blockquote>");
  expect(tgHtml).toContain("已合并 2 次");

  const card = buildFeishuCard({ ...fill!, count: 2 }) as {
    header: { template: string; title: { content: string } };
    elements: Array<{ tag: string; fields?: unknown[] }>;
  };
  expect(card.header.template).toBe("green");
  expect(card.header.title.content).toContain("成交通知 · EXAMPLEUSDT");
  expect(card.elements.some(el => el.tag === "div" && Array.isArray(el.fields))).toBe(true);

  // 2. HTML escaping in Telegram & risk reject formatting
  const risk = buildEventNotice({
    seq: 2,
    ts: now,
    topic: "trade.risk_reject",
    source: "strategy",
    payload: {
      mode: "live",
      accountId: "main",
      symbol: "BTCUSDT",
      code: "RISK_BLOCKED",
      reason: "symbol <BTCUSDT> not in allowedSymbols & blocked",
      source: "strategy",
      strategyId: "fixture-strategy@v1",
    },
  });
  expect(risk?.level).toBe("warn");
  expect(risk?.title).toBe("风控拦截 · BTCUSDT");
  const riskHtml = formatTelegramHtml(risk!);
  expect(riskHtml).toContain("&lt;BTCUSDT&gt;");
  expect(riskHtml).toContain("&amp;");

  // 3. Kill switch & crash alert localization
  const ks = buildEventNotice({
    seq: 3,
    ts: now,
    topic: "sys.kill_switch",
    source: "cli",
    payload: { scope: "global", enabled: true, cancel: true, includeConditional: false, actor: "trader", reason: "紧急风控" },
  });
  expect(ks?.title).toBe("熔断开关已开启");
  expect((buildFeishuCard(ks!) as { header: { template: string } }).header.template).toBe("red");

  // 4. _enqueued sys.notify is skipped to prevent double delivery
  const skipped = buildEventNotice({
    seq: 4,
    ts: now,
    topic: "sys.notify",
    source: "cli:trader",
    payload: { level: "info", title: "测试", body: "内容", _enqueued: true },
  });
  expect(skipped).toBeNull();
});

test("CoreNotifier compresses conditional order lifecycle + split fills into 2 notices (triggering + completed summary)", async () => {
  const db = openDb(":memory:", schema);
  try {
    const delivered: Notice[] = [];
    const notifier = new CoreNotifier(db, { telegram: undefined, feishu: undefined }, {
      feishu: async note => { delivered.push(note); },
    });

    const t0 = Date.now();
    // Case A: Exact exchange arrival order — TRIGGERING -> split ORDER_TRADE_UPDATE + fills -> TRIGGERED -> FINISHED
    notifier.observe({
      seq: 1, ts: t0, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "TAKE_PROFIT_MARKET", side: "SELL", positionSide: "BOTH",
        closePosition: true, triggerPrice: 120.5, status: "TRIGGERING",
        source: "external", algoId: "fixture-algo-1", clientAlgoId: "fixture-calgo-1",
      },
    }, t0);
    notifier.observe({
      seq: 2, ts: t0 + 1, topic: "trade.order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "STANDARD",
        orderType: "MARKET", side: "SELL", positionSide: "BOTH", status: "PARTIALLY_FILLED",
        qty: 30, filledQty: 10, avgPrice: 120.4, exchangeOrderId: "fixture-order-1", source: "external",
      },
    }, t0 + 1);
    notifier.observe({
      seq: 3, ts: t0 + 1, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-1",
        exchangeOrderId: "fixture-order-1", side: "SELL", positionSide: "BOTH",
        qty: 10, price: 120.4, fee: 0.4816, feeAsset: "USDT", realizedPnl: 25.5, source: "external",
      },
    }, t0 + 1);
    notifier.observe({
      seq: 4, ts: t0 + 1, topic: "trade.order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "STANDARD",
        orderType: "MARKET", side: "SELL", positionSide: "BOTH", status: "FILLED",
        qty: 30, filledQty: 30, avgPrice: 120.4, exchangeOrderId: "fixture-order-1", source: "external",
      },
    }, t0 + 1);
    notifier.observe({
      seq: 5, ts: t0 + 1, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-2",
        exchangeOrderId: "fixture-order-1", side: "SELL", positionSide: "BOTH",
        qty: 20, price: 120.4, fee: 0.9632, feeAsset: "USDT", realizedPnl: 51.0, source: "external",
      },
    }, t0 + 1);
    notifier.observe({
      seq: 6, ts: t0 + 3, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "TAKE_PROFIT_MARKET", side: "SELL", positionSide: "BOTH",
        closePosition: true, triggerPrice: 120.5, status: "TRIGGERED",
        source: "external", algoId: "fixture-algo-1", actualOrderId: "fixture-order-1",
      },
    }, t0 + 3);
    notifier.observe({
      seq: 7, ts: t0 + 3, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "TAKE_PROFIT_MARKET", side: "SELL", positionSide: "BOTH",
        closePosition: true, triggerPrice: 120.5, status: "FINISHED",
        source: "external", algoId: "fixture-algo-1", actualOrderId: "fixture-order-1",
      },
    }, t0 + 3);

    // Advance far past hold timers to confirm zero leaked standalone fill/triggered notices!
    while (await notifier.dispatchOne("feishu", t0 + 5_000)) {}
    expect(delivered).toHaveLength(2);
    expect(delivered[0].title).toBe("条件单触发中 · EXAMPLEUSDT");
    expect(delivered[0].summary).toContain("市价止盈");
    expect(delivered[0].summary).toContain("120.5");

    expect(delivered[1].title).toBe("条件单已完成 · EXAMPLEUSDT");
    expect(delivered[1].tone).toBe("green");
    expect(delivered[1].summary).toBe("市价止盈 · 卖出 30 @ 120.4");
    expect(delivered[1].fields).toEqual(expect.arrayContaining([
      { label: "成交数量", value: "30（2 笔）" },
      { label: "成交均价", value: "120.4" },
      { label: "成交额", value: "3,612.00 USDT" },
      { label: "已实现盈亏", value: "+76.50 USDT" },
      { label: "手续费", value: "1.4448 USDT" },
      { label: "触发价", value: "120.5" },
      { label: "条件单号", value: "fixture-algo-1" },
      { label: "订单号", value: "fixture-order-1" },
    ]));

    // Case B: Reverse order — FINISHED arrives BEFORE ORDER_TRADE_UPDATE / fills
    delivered.length = 0;
    const t1 = t0 + 10_000;
    notifier.observe({
      seq: 10, ts: t1, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "STOP_MARKET", side: "BUY", positionSide: "BOTH",
        closePosition: true, triggerPrice: 125, status: "TRIGGERING",
        source: "strategy", runId: "fixture-run-1", algoId: "fixture-algo-2",
      },
    }, t1);
    notifier.observe({
      seq: 11, ts: t1 + 2, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "STOP_MARKET", side: "BUY", positionSide: "BOTH",
        closePosition: true, triggerPrice: 125, status: "FINISHED",
        source: "strategy", runId: "fixture-run-1", algoId: "fixture-algo-2", actualOrderId: "fixture-order-2",
      },
    }, t1 + 2);
    // At t1 + 10ms, FINISHED is still waiting for child order fills (only TRIGGERING is due).
    while (await notifier.dispatchOne("feishu", t1 + 10)) {}
    expect(delivered.map(n => n.title)).toEqual(["条件单触发中 · EXAMPLEUSDT"]);

    // Child order fills arrive 25ms later -> FINISHED immediately flushes with aggregated fill summary!
    notifier.observe({
      seq: 12, ts: t1 + 25, topic: "trade.order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "STANDARD",
        orderType: "MARKET", side: "BUY", positionSide: "BOTH", status: "FILLED",
        qty: 40, filledQty: 40, avgPrice: 125.05, exchangeOrderId: "fixture-order-2", source: "strategy", runId: "fixture-run-1",
      },
    }, t1 + 25);
    notifier.observe({
      seq: 13, ts: t1 + 25, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-3",
        exchangeOrderId: "fixture-order-2", side: "BUY", positionSide: "BOTH",
        qty: 15, price: 125.02, fee: 0.75, feeAsset: "USDT", realizedPnl: -30.5, source: "strategy", runId: "fixture-run-1",
      },
    }, t1 + 25);
    notifier.observe({
      seq: 14, ts: t1 + 25, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-4",
        exchangeOrderId: "fixture-order-2", side: "BUY", positionSide: "BOTH",
        qty: 25, price: 125.068, fee: 1.25, feeAsset: "USDT", realizedPnl: -50.7, source: "strategy", runId: "fixture-run-1",
      },
    }, t1 + 25);

    while (await notifier.dispatchOne("feishu", t1 + 5_000)) {}
    expect(delivered).toHaveLength(2);
    expect(delivered[1].title).toBe("条件单已完成 · EXAMPLEUSDT");
    expect(delivered[1].summary).toBe("市价止损 · 买入 40 @ 125.05");
    expect(delivered[1].fields?.some(f => f.label === "成交数量" && f.value === "40（2 笔）")).toBe(true);
    expect(delivered[1].fields?.some(f => f.label === "已实现盈亏" && f.value === "-81.20 USDT")).toBe(true);

    // Case C: Resting LIMIT conditional order finishes with 0 fills, then fills later -> late fill still notifies!
    delivered.length = 0;
    const t2 = t0 + 25_000;
    notifier.observe({
      seq: 20, ts: t2, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "TAKE_PROFIT", side: "BUY", positionSide: "BOTH",
        qty: 10, triggerPrice: 110.5, price: 110.4, status: "TRIGGERING",
        source: "manual", algoId: "fixture-algo-3",
      },
    }, t2);
    notifier.observe({
      seq: 21, ts: t2 + 2, topic: "trade.order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "STANDARD",
        orderType: "LIMIT", side: "BUY", positionSide: "BOTH", status: "NEW",
        qty: 10, filledQty: 0, price: 110.4, exchangeOrderId: "fixture-order-3", source: "manual",
      },
    }, t2 + 2);
    notifier.observe({
      seq: 22, ts: t2 + 3, topic: "trade.algo_order", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", kind: "CONDITIONAL",
        orderType: "TAKE_PROFIT", side: "BUY", positionSide: "BOTH",
        qty: 10, triggerPrice: 110.5, price: 110.4, status: "FINISHED",
        source: "manual", algoId: "fixture-algo-3", actualOrderId: "fixture-order-3",
      },
    }, t2 + 3);
    while (await notifier.dispatchOne("feishu", t2 + 2_000)) {}
    expect(delivered.map(n => n.title)).toEqual(["条件单触发中 · EXAMPLEUSDT", "条件单已完成 · EXAMPLEUSDT"]);
    expect(delivered[1].fields?.some(f => f.label === "状态" && f.value === "已完成（挂单中）")).toBe(true);

    // 10s later the resting limit order fills -> delivers a normal 成交通知.
    notifier.observe({
      seq: 23, ts: t2 + 10_000, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-5",
        exchangeOrderId: "fixture-order-3", side: "BUY", positionSide: "BOTH",
        qty: 10, price: 110.4, fee: 0.2208, feeAsset: "USDT", realizedPnl: 30.0, source: "manual",
      },
    }, t2 + 10_000);
    while (await notifier.dispatchOne("feishu", t2 + 12_000)) {}
    expect(delivered).toHaveLength(3);
    expect(delivered[2].title).toBe("成交通知 · EXAMPLEUSDT");

    // Case D: Standalone non-algo order with 2 partial fills merges into 1 aggregated 成交通知.
    delivered.length = 0;
    const t3 = t0 + 45_000;
    notifier.observe({
      seq: 30, ts: t3, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-6",
        exchangeOrderId: "fixture-order-4", side: "SELL", positionSide: "BOTH",
        qty: 10, price: 120.3, fee: 0.48, feeAsset: "USDT", realizedPnl: 0, source: "manual",
      },
    }, t3);
    notifier.observe({
      seq: 31, ts: t3 + 5, topic: "trade.fill", source: "account:fixture-account",
      payload: {
        mode: "live", accountId: "fixture-account", symbol: "EXAMPLEUSDT", tradeId: "fixture-trade-7",
        exchangeOrderId: "fixture-order-4", side: "SELL", positionSide: "BOTH",
        qty: 20, price: 120.33, fee: 0.96, feeAsset: "USDT", realizedPnl: 0, source: "manual",
      },
    }, t3 + 5);
    while (await notifier.dispatchOne("feishu", t3 + 2_000)) {}
    expect(delivered).toHaveLength(1);
    expect(delivered[0].title).toBe("成交通知 · EXAMPLEUSDT");
    expect(delivered[0].summary).toBe("卖出 30 @ 120.32");
    expect(delivered[0].fields?.some(f => f.label === "成交数量" && f.value === "30（2 笔）")).toBe(true);
  } finally {
    db.close();
  }
});

test("CoreNotifier notifies strategy/plan online, offline, replacement, recovery, and default completion", async () => {
  const db = openDb(":memory:", schema);
  try {
    const delivered: Notice[] = [];
    const notifier = new CoreNotifier(db, { telegram: undefined, feishu: undefined }, {
      feishu: async note => { delivered.push(note); },
    });

    const t0 = Date.now();
    // Transient starting & handover states should not emit notifications.
    expect(buildEventNotice({
      seq: 1, ts: t0, topic: "sys.run_lifecycle", source: "core",
      payload: { runId: "r1", mode: "live", runKind: "strategy", accountId: "main", status: "starting", target: { strategyId: "grid@v1" } },
    })).toBeNull();
    expect(buildEventNotice({
      seq: 2, ts: t0, topic: "sys.run_lifecycle", source: "core",
      payload: { runId: "r1", mode: "live", runKind: "strategy", accountId: "main", status: "handover", target: { strategyId: "grid@v1" } },
    })).toBeNull();

    // 1. Fresh strategy online -> 长期策略已上线 (green)
    notifier.observe({
      seq: 3, ts: t0, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "r1", mode: "live", runKind: "strategy", accountId: "main", status: "active",
        transition: "started", restartCount: 0, actor: "trader", reason: "盘前上线",
        target: { strategyId: "grid@v1" },
      },
    }, t0);

    // 2. Crash recovery 10s later -> 长期策略已恢复运行 (must not be suppressed by initial launch cooldown!)
    notifier.observe({
      seq: 4, ts: t0 + 10_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "r1", mode: "live", runKind: "strategy", accountId: "main", status: "active",
        transition: "restarted", restartCount: 1,
        target: { strategyId: "grid@v1" },
      },
    }, t0 + 10_000);

    // 3. Core restart recovery 20s later -> 长期策略已恢复运行
    notifier.observe({
      seq: 5, ts: t0 + 20_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "r1", mode: "live", runKind: "strategy", accountId: "main", status: "active",
        transition: "recovered", restartCount: 0,
        target: { strategyId: "grid@v1" },
      },
    }, t0 + 20_000);

    // 4. Replacement offline + new version online
    notifier.observe({
      seq: 6, ts: t0 + 95_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "r1", mode: "live", runKind: "strategy", accountId: "main", status: "stopped",
        transition: "replaced", replacedByTarget: "grid@v2", handoverOrders: "adopt",
        startedAt: t0, endedAt: t0 + 95_000, actor: "trader", reason: "升级 v2",
        target: { strategyId: "grid@v1" },
      },
    }, t0 + 95_000);
    notifier.observe({
      seq: 7, ts: t0 + 96_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "r2", mode: "live", runKind: "strategy", accountId: "main", status: "active",
        transition: "replaced", replacedTarget: "grid@v1", restartCount: 0,
        actor: "trader", reason: "升级 v2",
        target: { strategyId: "grid@v2" },
      },
    }, t0 + 96_000);

    // 5. Normal manual stop -> 长期策略已下线 (blue)
    notifier.observe({
      seq: 8, ts: t0 + 186_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "r2", mode: "live", runKind: "strategy", accountId: "main", status: "stopped",
        startedAt: t0 + 96_000, endedAt: t0 + 186_000, actor: "trader", reason: "收盘停机",
        target: { strategyId: "grid@v2" },
      },
    }, t0 + 186_000);

    // 6. Plan completion notifies by default unless notifyOnComplete === false
    notifier.observe({
      seq: 9, ts: t0 + 200_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "p1", mode: "live", runKind: "plan", accountId: "main", status: "completed",
        startedAt: t0 + 190_000, endedAt: t0 + 200_000,
        completionSummary: { reason: "目标达成" },
        target: { planName: "btc-breakout.ts" },
      },
    }, t0 + 200_000);
    notifier.observe({
      seq: 10, ts: t0 + 205_000, topic: "sys.run_lifecycle", source: "core",
      payload: {
        runId: "p2", mode: "live", runKind: "plan", accountId: "main", status: "completed",
        notifyOnComplete: false,
        target: { planName: "silent-plan.ts" },
      },
    }, t0 + 205_000);

    while (await notifier.dispatchOne("feishu", t0 + 210_000)) {}
    expect(delivered.map(n => n.title)).toEqual([
      "长期策略已上线",
      "长期策略已恢复运行",
      "长期策略已恢复运行",
      "长期策略已下线",
      "长期策略已上线",
      "长期策略已下线",
      "战术计划已完成",
    ]);

    expect(delivered[0].tone).toBe("green");
    expect(delivered[0].summary).toContain("grid@v1 已上线");
    expect(delivered[0].fields).toEqual(expect.arrayContaining([
      { label: "目标", value: "grid@v1" },
      { label: "操作人", value: "trader" },
      { label: "备注", value: "盘前上线", inline: false },
    ]));

    expect(delivered[1].summary).toContain("第 1 次重启");
    expect(delivered[2].summary).toContain("服务重启后");

    expect(delivered[3].tone).toBe("blue");
    expect(delivered[3].summary).toContain("grid@v2 替换下线");
    expect(delivered[3].fields).toEqual(expect.arrayContaining([
      { label: "替换为", value: "grid@v2" },
      { label: "交接策略", value: "接管现有挂单" },
      { label: "运行时长", value: "1 分 35 秒" },
    ]));

    expect(delivered[4].summary).toContain("换版上线");
    expect(delivered[4].fields).toEqual(expect.arrayContaining([
      { label: "替换自", value: "grid@v1" },
    ]));

    expect(delivered[5].tone).toBe("blue");
    expect(delivered[5].summary).toContain("已停止运行并下线，账户锁已释放");
    expect(delivered[5].fields).toEqual(expect.arrayContaining([
      { label: "运行时长", value: "1 分 30 秒" },
      { label: "操作人", value: "trader" },
      { label: "备注", value: "收盘停机", inline: false },
    ]));

    expect(delivered[6].summary).toBe("目标达成");
    expect(delivered[6].fields).toEqual(expect.arrayContaining([
      { label: "运行时长", value: "10 秒" },
    ]));
  } finally {
    db.close();
  }
});
