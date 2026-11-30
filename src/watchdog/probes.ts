import { statfs } from "node:fs/promises";
import { socketPath, type HarnessConfig } from "../shared/config";
import { integer, num } from "../shared/http";
import { call } from "../shared/uds";

export type Issue = { key: string; message: string; level: "warn" | "critical" };

export type CoreHealth = {
  ok: boolean;
  pid?: number;
  eventLoopLagMs: number;
  seq: number;
  pendingStorageEvents: number;
  symbols?: string[];
  freshness: { mainnet?: Record<string, Record<string, number>> };
  accounts: { accountId: string; mode?: string; allowedSymbols?: string[]; ready: boolean; privateWsAt: number; error?: string }[];
  runs: { runId: string; status: string; alive: boolean; startedAt: number }[];
  notify?: { channels: string[]; pending: number; failures: number };
};

type StorageHealth = { ok: boolean; pid?: number; lastSeq?: number; availableBytes?: number };

const TOPIC_LABEL: Record<string, string> = {
  book_ticker: "最优挂单（book_ticker）",
  kline: "K 线（kline）",
  mark_price: "标记价格（mark_price）",
};

export function checkCore(core: CoreHealth, config: HarnessConfig, now = Date.now()): Issue[] {
  const settings = config.watchdog;
  const threshold = integer(settings.maxPublicWsStaleSec ?? 30, "maxPublicWsStaleSec", 1) * 1000;
  const privateWsStaleMs = integer(settings.maxPrivateWsStaleSec ?? 120, "maxPrivateWsStaleSec", 15) * 1000;
  const issues: Issue[] = [];

  if (core.eventLoopLagMs > integer(settings.maxEventLoopLagMs ?? 250, "maxEventLoopLagMs", 1)) {
    issues.push({ key: "core:loop", message: `quant-core 事件循环延迟过高（${Math.round(core.eventLoopLagMs)} ms）`, level: "critical" });
  }
  for (const ticker of core.symbols ?? config.symbols) {
    for (const topic of ["book_ticker", "kline", "mark_price"]) {
      const time = core.freshness.mainnet?.[ticker]?.[topic] ?? 0;
      if (now - time > threshold) {
        issues.push({ key: "market:" + ticker + ":" + topic, message: `${ticker} 主网${TOPIC_LABEL[topic] ?? topic}行情停滞`, level: "warn" });
      }
    }
  }
  for (const account of core.accounts) {
    if (!account.ready || now - account.privateWsAt > privateWsStaleMs) {
      issues.push({
        key: "account:" + account.accountId,
        message: `账户 ${account.accountId} 私有流断连或对账不可用` + (account.error ? "\n" + account.error : ""),
        level: "critical",
      });
    }
  }
  for (const run of core.runs) {
    if ((!run.alive && run.status === "active") || (run.status === "starting" && now - run.startedAt > 75_000)) {
      issues.push({ key: "run:" + run.runId, message: `托管脚本 ${run.runId} 处于异常状态（${run.status}）`, level: "critical" });
    }
  }
  if ((core.notify?.failures ?? 0) > 0) {
    issues.push({ key: "core:notify", message: `quant-core 内置消息推送失败正在重试（${core.notify!.failures} 条）`, level: "warn" });
  }
  return issues;
}

export async function probe(config: HarnessConfig) {
  const dir = config.dataDir;
  const timeoutMs = integer(config.watchdog.coreTimeoutMs ?? 2000, "coreTimeoutMs", 100, 30_000);
  const [coreResult, storageResult, disk] = await Promise.allSettled([
    call<CoreHealth>(socketPath(dir, "admin"), "/v1/health", { timeoutMs }),
    call<StorageHealth>(socketPath(dir, "storage"), "/v1/health", { timeoutMs }),
    statfs(dir),
  ]);

  const core = coreResult.status === "fulfilled" && coreResult.value.ok ? coreResult.value : undefined;
  const storage = storageResult.status === "fulfilled" && storageResult.value.ok ? storageResult.value : undefined;

  const issues: Issue[] = core
    ? checkCore(core, config)
    : [{ key: "service:core", message: "quant-core 服务失联或响应超时", level: "critical" }];

  if (!storage) {
    issues.push({ key: "service:storage", message: "quant-storage 存储服务不可用", level: "warn" });
  }
  const pending = core?.pendingStorageEvents ?? 0;
  if (storage && pending > integer(config.watchdog.maxStorageSeqLag ?? 5000, "maxStorageSeqLag", 0)) {
    issues.push({ key: "storage:lag", message: `quant-storage 待落盘事件积压（${pending} 条）`, level: "warn" });
  }
  if (disk.status === "fulfilled") {
    const bytes = disk.value.bavail * disk.value.bsize;
    if (bytes < num(config.watchdog.minDiskFreeGb ?? 5, "minDiskFreeGb", 0) * 1_000_000_000) {
      issues.push({ key: "storage:disk", message: `磁盘可用空间不足（仅剩 ${(bytes / 1_000_000_000).toFixed(2)} GB）`, level: "critical" });
    }
  }

  const liveSymbols = core?.accounts
    .filter(account => account.mode === "live" && account.allowedSymbols)
    .map(account => [account.accountId, account.allowedSymbols!] as const);

  return {
    coreAvailable: !!core,
    corePid: core?.pid,
    liveSymbols,
    issues,
    services: { core: !!core, storage: !!storage, watchdog: true },
    pendingStorageEvents: pending,
  };
}
