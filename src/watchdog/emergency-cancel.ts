import type { Database } from "bun:sqlite";
import { readFile, readdir } from "node:fs/promises";
import { connect } from "node:net";
import { corePidPath, credentials, socketPath, type HarnessConfig } from "../shared/config";
import { flag, integer, record } from "../shared/http";
import { BinanceRest, WeightBucket } from "../core/binance/signer";
import type { Issue } from "./probes";

export function emergencyPaths(includeConditional: boolean) {
  return includeConditional ? ["/fapi/v1/allOpenOrders", "/fapi/v1/algoOpenOrders"] : ["/fapi/v1/allOpenOrders"];
}

function pidExists(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === "EPERM";
  }
}

async function socketAccepts(path: string, timeoutMs = 500): Promise<boolean> {
  return new Promise(resolve => {
    const client = connect(path);
    const timer = setTimeout(() => { client.destroy(); resolve(false); }, timeoutMs);
    client.once("connect", () => { clearTimeout(timer); client.destroy(); resolve(true); });
    client.once("error", () => { clearTimeout(timer); resolve(false); });
  });
}

/**
 * Anti-split-brain verification: returns true if ANY quant-core process for this dataDir is still alive
 * (checked via recorded PID, state/core.pid, /proc cmdline scan, or live admin.sock listener).
 */
export async function detectLiveCoreProcess(dataDir: string, knownPid?: number): Promise<{ alive: boolean; reason?: string }> {
  // 1. Check last known PID from health probes.
  if (knownPid && pidExists(knownPid)) {
    const cmd = await readFile(`/proc/${knownPid}/cmdline`, "utf8").catch(() => "");
    if (cmd.includes("core/main.ts") || cmd.includes("core/kernel.ts") || cmd.includes("bun")) {
      return { alive: true, reason: `last known PID ${knownPid} is still running` };
    }
  }

  // 2. Check persisted state/core.pid file.
  try {
    const raw = JSON.parse(await readFile(corePidPath(dataDir), "utf8")) as { pid?: number };
    if (raw.pid && pidExists(raw.pid)) {
      const cmd = await readFile(`/proc/${raw.pid}/cmdline`, "utf8").catch(() => "");
      if (cmd.includes("core/main.ts") || cmd.includes("core/kernel.ts") || cmd.includes("bun")) {
        return { alive: true, reason: `core.pid (${raw.pid}) is still running` };
      }
    }
  } catch {}

  // 3. Scan /proc for any live quant-core bun process bound to the same dataDir / config.
  const entries = await readdir("/proc").catch(() => [] as string[]);
  for (const item of entries) {
    if (!/^\d+$/.test(item) || Number(item) === process.pid) continue;
    const cmd = await readFile(`/proc/${item}/cmdline`, "utf8").catch(() => "");
    if (!cmd.includes("src/core/main.ts") && !cmd.includes("src/core/kernel.ts")) continue;
    const env = await readFile(`/proc/${item}/environ`, "utf8").catch(() => "");
    if (env.includes(dataDir) || cmd.includes(dataDir) || !env.includes("QUANT_DATA_DIR=")) {
      return { alive: true, reason: `detected live quant-core process PID ${item}` };
    }
  }

  // 4. Check raw admin.sock listener responsiveness.
  if (await socketAccepts(socketPath(dataDir, "admin"))) {
    return { alive: true, reason: "admin.sock still accepts connections" };
  }

  return { alive: false };
}

export class EmergencyCancel {
  private failures = 0;
  private lastCorePid?: number;
  private readonly enabled: boolean;
  private readonly threshold: number;
  private readonly conditional: boolean;
  private readonly bucket: WeightBucket;
  private readonly checkCoreAlive: (dataDir: string, knownPid?: number) => Promise<{ alive: boolean; reason?: string }>;
  private readonly cancelImpl?: (accountId: string, symbol: string, path: string, signal: AbortSignal) => Promise<void>;

  constructor(
    private readonly db: Database,
    private readonly config: HarnessConfig,
    opts: {
      checkCoreAlive?: (dataDir: string, knownPid?: number) => Promise<{ alive: boolean; reason?: string }>;
      cancelImpl?: (accountId: string, symbol: string, path: string, signal: AbortSignal) => Promise<void>;
    } = {},
  ) {
    const policy = record(config.watchdog.emergencyCancel ?? {});
    this.enabled = flag(policy.enabled, "emergencyCancel.enabled");
    this.conditional = flag(policy.includeConditional, "emergencyCancel.includeConditional");
    this.threshold = integer(policy.consecutiveFailures ?? 6, "emergencyCancel.consecutiveFailures", 2);
    this.bucket = new WeightBucket(config.binance.ipWeightLimitPerMin);
    this.checkCoreAlive = opts.checkCoreAlive ?? detectLiveCoreProcess;
    this.cancelImpl = opts.cancelImpl;
  }

  get consecutiveFailures() { return this.failures; }

  async inspect(coreAvailable: boolean, signal: AbortSignal, corePid?: number): Promise<Issue[]> {
    if (coreAvailable) {
      if (corePid) this.lastCorePid = corePid;
      if (this.failures || this.db.query("SELECT 1 FROM emergency_done LIMIT 1").get()) {
        this.db.query("DELETE FROM emergency_done").run();
      }
      this.failures = 0;
      return [];
    }

    this.failures++;
    if (!this.enabled || this.failures < this.threshold) return [];

    // Anti-split-brain guard: NEVER cancel orders while quant-core process is still alive!
    const liveness = await this.checkCoreAlive(this.config.dataDir, this.lastCorePid);
    if (liveness.alive) {
      return [{
        key: "emergency:split-brain",
        level: "critical",
        message: `已拦截应急撤单（防脑裂保护）：quant-core 连续无响应 ${this.failures} 次，但检测到进程仍存活（${liveness.reason}）`,
      }];
    }

    const issues: Issue[] = [];
    for (const [id, acctConfig] of Object.entries(this.config.liveAccounts)) {
      try {
        for (const symbol of acctConfig.allowedSymbols) {
          for (const path of emergencyPaths(this.conditional)) {
            if (signal.aborted) return issues;
            const key = id + ":" + symbol + ":" + path;
            if (this.db.query("SELECT 1 FROM emergency_done WHERE key=?").get(key)) continue;
            if (this.cancelImpl) {
              await this.cancelImpl(id, symbol, path, signal);
            } else {
              const params = credentials(this.config, "live", id);
              const rest = new BinanceRest(this.config.binance.mainnetRest, this.bucket, params);
              await rest.request(path, { symbol }, { signed: true, priority: true, method: "DELETE", signal });
            }
            this.db.query("INSERT INTO emergency_done VALUES (?,?)").run(key, Date.now());
          }
        }
        issues.push({
          key: "emergency:" + id,
          message: `已确认 quant-core 停止，账户 ${id} 应急撤单完成（${this.conditional ? "普通单 + 条件单" : "普通挂单"}）`,
          level: "critical",
        });
      } catch (error) {
        issues.push({
          key: "emergency:" + id,
          message: `账户 ${id} 应急撤单失败，等待重试\n${(error as Error).message}`,
          level: "critical",
        });
      }
    }
    return issues;
  }
}
