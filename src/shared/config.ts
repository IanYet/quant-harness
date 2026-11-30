import { readFileSync, statSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { dirname, join } from "node:path";
import { harnessConfigPath, resolveLocalPath, runtimeDataDirectory } from "../../packages/tools/paths";
import type { NormalizedT3ModelSelection } from "@quant/tools";
import { bad, flag, ID, integer, oneOf, record, str, stringList, SYMBOL } from "./http";
import { normalizeT3ModelSelection } from "./t3-model";

export type AccountMode = "live" | "shadow";
export type RunMode = AccountMode | "watcher";
export type RunKind = "strategy" | "plan" | "watcher";
export type MarketSource = "mainnet" | "testnet";
export type PositionMode = "auto" | "hedge" | "oneway";

export interface RiskLimits {
  maxLeverage: number;
  maxOrdersPerMin: number;
}

export interface AccountConfig {
  allowedSymbols: string[];
  marginType: "CROSSED" | "ISOLATED";
  positionMode: PositionMode;
  initialLeverage: number;
  risk: RiskLimits;
  labels: string[];
  credentialFile?: string;
}

export interface BinanceConfig {
  mainnetRest: string;
  mainnetWs: string;
  testnetRest: string;
  testnetWs: string;
  ipWeightLimitPerMin: number;
  publicRestCacheTtlMs: Record<string, number>;
}

export interface T3Config {
  enabled: boolean;
  credentialFile?: string;
  dedupCooldownSec: number;
  dailyMaxTasks: number;
  maxPerRunPerHour: number;
  defaultProfile?: string;
  profiles?: Record<string, NormalizedT3ModelSelection>;
}

export type Service = "admin" | "runtime" | "storage";

const credentialFilename = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\.json$/;
export const configPath = harnessConfigPath;
export const dataPath = () => dataDirOverride() ?? config().dataDir;
export const socketPath = (dir: string, name: Service) => join(dir, "run", name + ".sock");
export const watchdogStatusPath = (dir: string) => join(dir, "state", "watchdog-status.json");
export const corePidPath = (dir: string) => join(dir, "state", "core.pid");

function dataDirOverride() {
  const dir = process.env.QUANT_DATA_DIR;
  return dir === undefined ? undefined : resolveLocalPath(str(dir, "QUANT_DATA_DIR"));
}

function risk(value: unknown): RiskLimits {
  const obj = record(value ?? {});
  return {
    maxLeverage: integer(obj.maxLeverage ?? 20, "maxLeverage", 1, 125),
    maxOrdersPerMin: integer(obj.maxOrdersPerMin ?? 30, "maxOrdersPerMin", 1, 1200),
  };
}

function accounts(value: unknown, fallbackRisk?: RiskLimits): Record<string, AccountConfig> {
  return Object.fromEntries(Object.entries(record(value ?? {})).map(([name, raw]) => {
    str(name, "accountId", ID);
    if (name === "global") bad("global is reserved for the global Kill Switch");
    const v = record(raw);
    const limits = v.risk !== undefined ? risk(v.risk) : (fallbackRisk ?? risk({}));
    const allowedSymbols = stringList(v.allowedSymbols, "allowedSymbols", SYMBOL);
    return [name, {
      allowedSymbols,
      marginType: oneOf(v.marginType ?? "CROSSED", "marginType", ["CROSSED", "ISOLATED"]),
      positionMode: oneOf(v.positionMode ?? "auto", "positionMode", ["auto", "hedge", "oneway"]),
      initialLeverage: integer(v.initialLeverage ?? 1, "initialLeverage", 1, 125),
      risk: limits,
      labels: stringList(v.labels ?? [], "labels"),
      credentialFile: v.credentialFile === undefined ? undefined : str(v.credentialFile, "credentialFile", credentialFilename),
    }];
  }));
}

function endpoint(value: unknown, fallback: string, protocol: string): string {
  const url = new URL(str(value ?? fallback, "Binance URL"));
  if (url.protocol !== protocol || url.username || url.password || url.search || url.hash) bad("Invalid Binance endpoint");
  return url.href.replace(/\/$/, "");
}

export function config() {
  const file = configPath();
  const raw = record(JSON.parse(readFileSync(file, "utf8")));
  const b = record(raw.binance ?? {});
  const shadow = record(raw.shadow ?? {});
  const t3Raw = record(raw.t3 ?? {});
  const dataDir = dataDirOverride() ?? runtimeDataDirectory(file, raw.dataDir == null ? undefined : str(raw.dataDir, "dataDir"));
  const secretsDir = dirname(file);
  const defaultSymbol = str(raw.defaultSymbol ?? "BTCUSDT", "defaultSymbol", SYMBOL);
  const liveAccounts = accounts(raw.accounts);
  const rawSymbols = Array.isArray(raw.symbols) && raw.symbols.length === 0 ? undefined : raw.symbols;
  const derivedSymbols = [...new Set([defaultSymbol, ...Object.values(liveAccounts).flatMap(account => account.allowedSymbols)])];
  const symbols = stringList(rawSymbols ?? derivedSymbols, "symbols", SYMBOL);
  if (!symbols.includes(defaultSymbol)) bad("symbols must contain defaultSymbol");

  const binance: BinanceConfig = {
    mainnetRest: endpoint(b.mainnetRest, "https://fapi.binance.com", "https:"),
    mainnetWs: endpoint(b.mainnetWs, "wss://fstream.binance.com", "wss:"),
    testnetRest: endpoint(b.testnetRest, "https://demo-fapi.binance.com", "https:"),
    testnetWs: endpoint(b.testnetWs, "wss://demo-fstream.binance.com", "wss:"),
    ipWeightLimitPerMin: integer(b.ipWeightLimitPerMin ?? 1800, "ipWeightLimitPerMin", 100),
    publicRestCacheTtlMs: Object.fromEntries(Object.entries(record(b.publicRestCacheTtlMs ?? {}))
      .map(([key, value]) => [key, integer(value, key, 0, 3_600_000)])),
  };
  if (new URL(binance.mainnetRest).origin === new URL(binance.testnetRest).origin ||
      new URL(binance.mainnetWs).origin === new URL(binance.testnetWs).origin) {
    bad("Binance mainnet and Demo endpoints must be distinct");
  }
  for (const value of [binance.mainnetRest, binance.mainnetWs]) {
    if (/(^|[.-])(demo|testnet)([.-]|$)|binancefuture\.com$/i.test(new URL(value).hostname)) {
      bad("Mainnet market settings resolve to a test environment");
    }
  }

  const shadowRisk = risk(shadow.risk);
  const shadowAccounts = accounts(shadow.accounts, shadowRisk);
  const shadowMarketSource = oneOf(shadow.marketSource ?? "testnet", "shadow.marketSource", ["testnet", "mainnet"]);
  if (Object.keys(liveAccounts).some(id => Object.hasOwn(shadowAccounts, id))) {
    bad("Live and shadow account IDs must be distinct");
  }

  const rawProfiles = record(t3Raw.profiles ?? {});
  const profiles: Record<string, NormalizedT3ModelSelection> = Object.fromEntries(
    Object.entries(rawProfiles).map(([name, val]) => [
      str(name, "t3.profiles key", ID),
      normalizeT3ModelSelection(val, "t3.profiles." + name),
    ]),
  );
  const defaultProfile = t3Raw.defaultProfile === undefined || t3Raw.defaultProfile === ""
    ? undefined
    : str(t3Raw.defaultProfile, "t3.defaultProfile", ID);
  if (defaultProfile && !Object.hasOwn(profiles, defaultProfile)) {
    bad("t3.defaultProfile references unknown profile: " + defaultProfile);
  }

  const t3: T3Config = {
    enabled: flag(t3Raw.enabled, "t3.enabled", false),
    credentialFile: t3Raw.credentialFile === undefined ? undefined : str(t3Raw.credentialFile, "t3.credentialFile", credentialFilename),
    dedupCooldownSec: integer(t3Raw.dedupCooldownSec ?? 300, "t3.dedupCooldownSec", 0, 86_400),
    dailyMaxTasks: integer(t3Raw.dailyMaxTasks ?? 50, "t3.dailyMaxTasks", 1, 10_000),
    maxPerRunPerHour: integer(t3Raw.maxPerRunPerHour ?? 10, "t3.maxPerRunPerHour", 1, 1000),
    defaultProfile,
    profiles,
  };

  return {
    dataDir,
    secretsDir,
    defaultSymbol,
    symbols,
    binance,
    liveAccounts,
    shadowAccounts,
    shadowMarketSource,
    im: record(raw.im ?? {}),
    t3,
    watchdog: record(raw.watchdog ?? {}),
  };
}

export type HarnessConfig = ReturnType<typeof config>;

export async function initLayout(dir: string) {
  await Promise.all([
    ...["run", "db", "state/checkpoints", "strategies/_drafts", "plans", "scripts/watchers", "scripts/research", "artifacts", "logs"]
      .map(path => mkdir(join(dir, path), { mode: 0o750, recursive: true })),
    mkdir(join(dir, "secrets"), { mode: 0o700, recursive: true }),
  ]);
}

export function readSecret(dir: string, file: string): Record<string, unknown> {
  const path = join(dir, str(file, "credential filename", credentialFilename));
  try {
    const info = statSync(path);
    if (!info.isFile() || (info.mode & 0o077) !== 0) throw new Error("Restrict permissions on " + path + " to 0600");
    const text = readFileSync(path, "utf8");
    let value: unknown;
    try { value = JSON.parse(text); } catch { throw new Error("Invalid credential JSON at " + path); }
    return record(value, "Expected a credential object in " + path);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return {};
    throw error;
  }
}

export function credentials(cfg: HarnessConfig, mode: AccountMode, id: string) {
  const map = mode === "live" ? cfg.liveAccounts : cfg.shadowAccounts;
  const account = Object.hasOwn(map, id) ? map[id] : bad("Unknown " + mode + " account " + id);
  const entries = account.credentialFile ? undefined : record(
    readSecret(cfg.secretsDir, "secrets.exchange.json")[mode === "live" ? "accounts" : "shadow"] ?? {},
  );
  const v = account.credentialFile ? readSecret(cfg.secretsDir, account.credentialFile) :
    record(entries && Object.hasOwn(entries, id) ? entries[id] : undefined, "Missing " + mode + " credentials for " + id);
  return { apiKey: str(v.apiKey, "apiKey"), apiSecret: str(v.apiSecret, "apiSecret") };
}
