import { unlink } from "node:fs/promises";
import { join } from "node:path";
import coreSchema from "./core.sql" with { type: "text" };
import { serviceAuth } from "../shared/auth";
import { config, corePidPath, initLayout } from "../shared/config";
import { openDb } from "../shared/db";
import { atomicFile, canonical } from "../shared/fs";
import { bad } from "../shared/http";
import { imSettings } from "../shared/im";
import { startAdmin, Control } from "./admin-server";
import { AccountPool } from "./binance/pool";
import { PublicMarket } from "./binance/public-ws";
import { WeightBucket } from "./binance/signer";
import { Checkpoints } from "./checkpoint";
import { EventBus } from "./event-bus";
import { CoreNotifier } from "./notify";
import { Orders } from "./orders";
import { startRuntime } from "./runtime-server";
import { Supervisor } from "./supervisor";
import { T3WebhookDispatcher } from "./t3-webhook";

const shutdown = Promise.withResolvers<void>();
globalThis.addEventListener("message", (event: MessageEvent) => {
  if (event.data === "shutdown") shutdown.resolve();
});

const settings = config();
await initLayout(settings.dataDir);
await atomicFile(corePidPath(settings.dataDir), JSON.stringify({ pid: process.pid, startedAt: Date.now() }), 0o640);

const auth = await serviceAuth(settings.dataDir);
const db = openDb(join(settings.dataDir, "state/core.db"), coreSchema, 0o600);
const bus = new EventBus(db);

// Independent WeightBuckets for mainnet vs testnet so Demo rate limits never stall live trading!
const buckets = {
  mainnet: new WeightBucket(settings.binance.ipWeightLimitPerMin),
  testnet: new WeightBucket(settings.binance.ipWeightLimitPerMin),
};

const notifier = new CoreNotifier(db, imSettings(settings));
const unsubscribeNotifier = bus.subscribe(event => notifier.observe(event));
const t3 = new T3WebhookDispatcher(db, settings);

const market = new PublicMarket(settings, bus, buckets);
const orders = new Orders(bus, new Map(), Number(settings.watchdog.maxPublicWsStaleSec ?? 30) * 1000);
const pool = new AccountPool(settings, orders, market, buckets);
const checkpoints = new Checkpoints(settings.dataDir, bus);
const supervisor = new Supervisor(settings, bus, orders, checkpoints);
const control = new Control(supervisor);

await supervisor.cleanOrphans();
market.configure(settings);
pool.start();

const notifyAbort = new AbortController();
const notifyLoop = notifier.run(notifyAbort.signal);

let expected = performance.now() + 500;
let lag = 0;
const loop = setInterval(() => {
  const now = performance.now();
  lag = Math.max(0, now - expected);
  expected = now + 500;
}, 500);

const health = () => ({
  ok: true,
  pid: process.pid,
  eventLoopLagMs: lag,
  seq: bus.watermark,
  pendingStorageEvents: bus.pending("storage"),
  symbols: settings.symbols,
  ...market.health(),
  accounts: [...orders.accounts.values()].map(account => ({
    mode: account.mode,
    accountId: account.id,
    allowedSymbols: account.config.allowedSymbols,
    ...account.healthy(),
  })),
  runs: supervisor.health(),
  notify: notifier.health(),
  t3: t3.health(),
});

const reload = async () => {
  const next = config();
  if (next.dataDir !== settings.dataDir || next.secretsDir !== settings.secretsDir || next.defaultSymbol !== settings.defaultSymbol ||
      canonical(next.binance) !== canonical(settings.binance)) {
    bad("Data directory, credential directory, default symbol and Binance endpoints require a service restart");
  }
  pool.validateReload(next);
  const nextIm = imSettings(next);
  market.configure(next);
  pool.reload(next);
  notifier.reload(nextIm);
  t3.reload(next);
  const before = settings.symbols;
  settings.symbols = next.symbols;
  settings.liveAccounts = next.liveAccounts;
  settings.shadowAccounts = next.shadowAccounts;
  settings.shadowMarketSource = next.shadowMarketSource;
  settings.im = next.im;
  settings.t3 = next.t3;
  return {
    reloaded: true,
    symbols: next.symbols,
    added: next.symbols.filter(symbol => !before.includes(symbol)),
    removed: before.filter(symbol => !next.symbols.includes(symbol)),
  };
};

const [admin, runtime] = await Promise.all([
  startAdmin(control, auth, market, notifier, t3, health, reload),
  startRuntime(supervisor, market, t3),
]);

const recover = setInterval(() => supervisor.recover(), 2000);
const prune = setInterval(() => bus.prune(), 60_000);
supervisor.recover();
console.log("quant-core listening on " + admin.url + " and " + runtime.url);

await shutdown.promise;
clearInterval(loop);
clearInterval(recover);
clearInterval(prune);
await supervisor.shutdown();
unsubscribeNotifier();
notifyAbort.abort();
await Promise.all([admin.stop(true), runtime.stop(true), notifyLoop, t3.drain()]);
market.close();
await pool.close();
await checkpoints.drain();
db.close();
await unlink(corePidPath(settings.dataDir)).catch(() => {});
globalThis.postMessage("stopped");
