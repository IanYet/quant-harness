import { unlink } from "node:fs/promises";
import { join } from "node:path";
import { config, initLayout, watchdogStatusPath } from "../shared/config";
import { openDb } from "../shared/db";
import { atomicFile } from "../shared/fs";
import { integer } from "../shared/http";
import { imSettings } from "../shared/im";
import { EmergencyCancel } from "./emergency-cancel";
import { FallbackAlerts } from "./fallback-alert";
import { probe } from "./probes";

const settings = config();
await initLayout(settings.dataDir);
const db = openDb(join(settings.dataDir, "state/watchdog.db"), [
  "CREATE TABLE incidents(key TEXT PRIMARY KEY,message TEXT NOT NULL,next_send INTEGER NOT NULL);",
  "CREATE TABLE emergency_done(key TEXT PRIMARY KEY, ts INTEGER NOT NULL);",
  "CREATE TABLE fallback_outbox(id INTEGER PRIMARY KEY, channel TEXT NOT NULL, note TEXT NOT NULL, due INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0);",
].join("\n"), 0o600);

const emergency = new EmergencyCancel(db, settings);
const alerts = new FallbackAlerts(imSettings(settings), db);
const abort = new AbortController();
for (const signal of ["SIGTERM", "SIGINT"] as const) process.once(signal, () => abort.abort());
const intervalSec = integer(settings.watchdog.intervalSec ?? 10, "intervalSec", 1, 300);
const interval = intervalSec * 1000;
const statusFile = watchdogStatusPath(settings.dataDir);
const outbox = alerts.deliver(abort.signal);

async function writeStatus(doc: Record<string, unknown>) {
  await atomicFile(statusFile, JSON.stringify(doc), 0o640).catch(() => {});
}

await writeStatus({ ok: true, healthy: true, pid: process.pid, intervalSec, checkedAt: Date.now(), issues: [] });
console.log("quant-watchdog running (pid=" + process.pid + ", interval=" + intervalSec + "s)");

// Brief startup grace period so simultaneous boot with quant-core/quant-storage avoids spurious initial alerts.
await new Promise<void>(resolve => {
  function stop() { clearTimeout(timer); abort.signal.removeEventListener("abort", stop); resolve(); }
  const timer = setTimeout(stop, Math.min(3000, interval));
  abort.signal.addEventListener("abort", stop, { once: true });
});

while (!abort.signal.aborted) {
  const started = Date.now();
  try {
    const current = await probe(settings);
    for (const [id, symbols] of current.liveSymbols ?? []) {
      if (Object.hasOwn(settings.liveAccounts, id)) settings.liveAccounts[id].allowedSymbols = symbols;
    }
    const cancellationIssues = await emergency.inspect(current.coreAvailable, abort.signal, current.corePid);
    const issues = [...current.issues, ...cancellationIssues];
    alerts.update(issues);
    await writeStatus({
      ok: true,
      healthy: !issues.length,
      pid: process.pid,
      intervalSec,
      checkedAt: Date.now(),
      consecutiveCoreFailures: emergency.consecutiveFailures,
      services: current.services,
      pendingStorageEvents: current.pendingStorageEvents,
      issues,
    });
  } catch (error) {
    console.warn("Watchdog cycle failed", (error as Error).message);
    await writeStatus({
      ok: true,
      healthy: false,
      pid: process.pid,
      intervalSec,
      checkedAt: Date.now(),
      detail: (error as Error).message,
    });
  }
  if (!abort.signal.aborted) {
    const delay = Math.max(100, interval - (Date.now() - started));
    await new Promise<void>(resolve => {
      function stop() { clearTimeout(timer); abort.signal.removeEventListener("abort", stop); resolve(); }
      const timer = setTimeout(stop, delay);
      abort.signal.addEventListener("abort", stop, { once: true });
    });
  }
}

await outbox;
db.close();
await unlink(statusFile).catch(() => {});
