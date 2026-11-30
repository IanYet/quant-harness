#!/usr/bin/env bun
import { readFile } from "node:fs/promises";
import type { ControlRequest } from "../shared/control-client";
import {
  backtestRun, controlClient, get, killSwitch, liveStart, manualTrade, notifySend,
  planStart, post, runStart, runStop, strategySeal, strategyTag, t3Status, t3Trigger,
} from "../shared/control-client";
import { dataPath, watchdogStatusPath } from "../shared/config";
import { bad, Fault, oneOf, str } from "../shared/http";
import { effortOptionId, inferProviderFromModel, normalizeT3Options } from "../shared/t3-model";

const booleanFlags = new Set([
  "--json", "--backfill", "--persistent", "--include-conditional", "--cancel-open",
  "--reset-state", "--no-notify", "--no-agent", "--price-protect", "--close-position",
]);
const component = encodeURIComponent;
const target = (value: string) => value.includes("@") && !value.includes("/") ? { strategyId: value } : { draftPath: value };

class Options {
  readonly words: string[] = [];
  private readonly options = new Map<string, string | true>();

  constructor(args: string[]) {
    for (let i = 0; i < args.length; i++) {
      const arg = args[i];
      if (!arg.startsWith("--")) { this.words.push(arg); continue; }
      const [name, inline] = arg.split(/=(.*)/s, 2);
      if (this.options.has(name)) bad("Repeated option " + name);
      const value = inline ?? (booleanFlags.has(name) ? true : args[++i]);
      if (value === undefined || (inline === undefined && typeof value === "string" && value.startsWith("--"))) {
        bad("Missing value for " + name);
      }
      this.options.set(name, value);
    }
  }

  word(name: string) { return str(this.words.shift(), name); }
  text(name: string) {
    const value = this.options.get("--" + name);
    this.options.delete("--" + name);
    return value === undefined ? undefined : str(value, name);
  }
  bool(name: string) {
    const value = this.options.get("--" + name);
    this.options.delete("--" + name);
    if (value === undefined) return undefined;
    return value === true || oneOf(value, name, ["true", "false"]) === "true";
  }
  number(name: string) {
    const value = this.text(name);
    if (value === undefined) return undefined;
    if (!Number.isFinite(Number(value))) bad("Invalid " + name);
    return Number(value);
  }
  time(name: string) {
    const value = this.text(name);
    if (value === undefined) return undefined;
    const time = /^\d+$/.test(value) ? Number(value) : Date.parse(value);
    if (!Number.isSafeInteger(time) || time < 0) bad("Invalid " + name + " date");
    return time;
  }
  list(name: string) { return this.text(name)?.split(",").map(item => item.trim()).filter(Boolean); }
  json(name: string) {
    const value = this.text(name);
    if (value === undefined) return undefined;
    try { return JSON.parse(value) as unknown; } catch { return bad("Invalid JSON for " + name); }
  }
  done() {
    if (this.words.length || this.options.size) {
      bad("Unexpected arguments " + [...this.words, ...this.options.keys()].join(" "));
    }
  }
}

const common = (options: Options) => ({ reason: options.text("reason") });
const range = (options: Options) => ({ start: options.time("start"), end: options.time("end"), limit: options.number("limit") });
const caps = (options: Options) => {
  const accountRead = options.list("account-read");
  return {
    accountRead: accountRead?.[0] === "*" ? "*" : accountRead,
    notify: options.bool("no-notify") ? false : undefined,
    agentTask: options.bool("no-agent") ? false : undefined,
  };
};

function dispatch(command: string, args: Options): ControlRequest {
  if (command === "reload") return post("admin", "/v1/reload", common(args), 60_000);
  if (command === "kill" || command === "unkill") {
    return killSwitch(command === "kill", {
      scope: args.word("scope"),
      cancelOpenOrders: args.bool("cancel-open"),
      includeConditional: args.bool("include-conditional"),
      ...common(args),
    });
  }
  const sub = args.word("subcommand");
  switch (command + " " + sub) {
    case "market snapshot": return get("admin", "/v1/market/snapshot", { symbol: args.words.shift() });
    case "market klines": return get("storage", "/v1/market/klines", {
      interval: args.word("interval"), symbol: args.text("symbol"), ...range(args), backfill: args.bool("backfill"),
    }, 10 * 60_000);
    case "market funding": return get("storage", "/v1/market/funding-rates", {
      symbol: args.text("symbol"), ...range(args), backfill: args.bool("backfill"),
    }, 120_000);
    case "market liquidations": return get("storage", "/v1/market/liquidations", { symbol: args.text("symbol"), ...range(args) });
    case "market depth": return get("admin", "/v1/market/rest/depth", { symbol: args.text("symbol"), limit: args.number("limit") });
    case "market oi": return get("admin", "/v1/market/rest/open-interest-hist", { symbol: args.text("symbol"), period: args.text("period"), ...range(args) });
    case "market ls-ratio": {
      const group = oneOf(args.word("kind"), "kind", ["top_accounts", "top_positions", "global_accounts"]);
      return get("admin", "/v1/market/rest/" + {
        top_accounts: "top-ls-accounts", top_positions: "top-ls-positions", global_accounts: "global-ls-accounts",
      }[group], { symbol: args.text("symbol"), period: args.text("period"), ...range(args) });
    }
    case "market taker-volume": return get("admin", "/v1/market/rest/taker-volume", { symbol: args.text("symbol"), period: args.text("period"), ...range(args) });
    case "market rest": return get("admin", "/v1/market/rest/" + component(args.word("endpoint")), {
      symbol: args.text("symbol"), period: args.text("period"), interval: args.text("interval"), ...range(args),
    });
    case "accounts list": return get("admin", "/v1/accounts");
    case "accounts state": return get("admin", "/v1/accounts/" + component(args.word("accountId")) + "/state");
    case "ledger query": return get("storage", "/v1/ledger/query", {
      accountId: args.text("account"), mode: args.text("mode"), type: args.text("type"), symbol: args.text("symbol"),
      runId: args.text("run-id"), strategyId: args.text("strategy-id"),
      ...range(args), after_seq: args.number("after-seq"), through_seq: args.number("through-seq"),
    });
    case "ledger pnl": return get("storage", "/v1/ledger/pnl", {
      target: args.words.shift(), mode: args.text("mode"), window: args.text("window"), symbol: args.text("symbol"),
      runId: args.text("run-id"), strategyId: args.text("strategy-id"), accountId: args.text("account"),
    });
    case "state inspect": {
      const namespace = args.word("namespace");
      const version = args.number("version");
      return version === undefined ? get("admin", "/v1/state/" + component(namespace)) : get("storage", "/v1/checkpoints", { namespace, version });
    }
    case "strategy search": return get("storage", "/v1/strategies/search", {
      family: args.text("family"), lifecycle: args.text("lifecycle"), style: args.text("style"), regime: args.text("regime"),
      account_fit: args.text("account-fit"), factor: args.text("factor"),
    });
    case "strategy get": return get("storage", "/v1/strategies/" + component(args.word("strategyId")));
    case "strategy fork": return post("storage", "/v1/strategies/fork", {
      fromStrategyId: args.word("fromStrategyId"), draftName: args.word("draftName"), reason: args.text("reason"),
    });
    case "strategy validate": return post("storage", "/v1/scripts/validate", {
      path: args.word("path"), kind: args.text("kind") ?? args.text("mode") ?? "strategy",
    }, 60_000);
    case "strategy seal": return strategySeal({
      draftPath: args.word("draftPath"), family: args.text("family"), tags: args.json("tags"),
      summary: args.text("summary"), lifecycle: args.text("lifecycle"), parentId: args.text("parent"),
    });
    case "strategy tag": return strategyTag(args.word("strategyId"), {
      tags: args.json("tags"), note: args.text("note"), lifecycle: args.text("lifecycle"), author: args.text("author"),
    });
    case "backtest run": return backtestRun({
      ...target(args.word("target")), start: args.time("start"), end: args.time("end"),
      symbols: args.list("symbols"), params: args.json("params"), timeoutSec: args.number("timeout-sec"),
    });
    case "live start": return liveStart({
      strategyId: args.word("strategyId"), accountId: args.text("account"),
      handoverOrders: args.text("handover"), includeConditional: args.bool("include-conditional"),
      resetState: args.bool("reset-state"), capabilities: caps(args), ...common(args),
    });
    case "plan start": return planStart({
      planPath: args.word("planPath"), accountId: args.text("account"), mode: args.text("mode") ?? "live",
      handoverOrders: args.text("handover"), includeConditional: args.bool("include-conditional"),
      resetState: args.bool("reset-state"), persistent: args.bool("persistent"),
      marketSource: args.text("market-source"), capabilities: caps(args), ...common(args),
    });
    case "run list": return get("admin", "/v1/runs", { mode: args.text("mode"), runKind: args.text("kind"), status: args.text("status") });
    case "run logs": return get("storage", "/v1/logs/" + component(args.word("runId")), {
      tail: args.number("tail"), since: args.time("since"), grep: args.text("grep"),
    });
    case "run start": {
      const mode = oneOf(args.word("mode"), "mode", ["watcher", "shadow"]);
      const script = args.word("target");
      return runStart({
        mode,
        ...(mode === "watcher"
          ? { entryPath: script, stateName: args.text("state-name"), persistent: args.bool("persistent") }
          : { ...target(script), accountId: args.text("account"), marketSource: args.text("market-source") }),
        capabilities: caps(args),
        ...common(args),
      });
    }
    case "run stop": return runStop(args.word("runId"), common(args));
    case "trade order": return manualTrade(args.word("accountId"), "order", {
      action: args.word("action"),
      params: {
        symbol: args.text("symbol"), type: args.text("type"), qty: args.number("qty"),
        closePosition: args.bool("close-position"),
        clientOrderId: args.text("client-order-id"), price: args.number("price"), triggerPrice: args.number("trigger-price"),
        timeInForce: args.text("time-in-force"), workingType: args.text("working-type"), callbackRate: args.number("callback-rate"),
        activationPrice: args.number("activation-price"), protection: args.text("protection"),
        priceProtect: args.bool("price-protect"),
      },
      ...common(args),
    });
    case "trade cancel": return manualTrade(args.word("accountId"), "cancel", {
      orderId: args.text("order-id"), algoId: args.text("algo-id"),
      clientOrderId: args.text("client-order-id"), symbol: args.text("symbol"), ...common(args),
    });
    case "trade cancel-all": return manualTrade(args.word("accountId"), "cancel-all", {
      symbol: args.text("symbol"), includeConditional: args.bool("include-conditional"), ...common(args),
    });
    case "trade leverage": return manualTrade(args.word("accountId"), "leverage", {
      leverage: Number(args.word("leverage")), symbol: args.text("symbol"), ...common(args),
    });
    case "notify send": return notifySend({
      level: args.text("level") ?? "info", title: args.text("title"), body: args.text("body"),
      dedupKey: args.text("dedup-key"), cooldownSec: args.number("cooldown-sec"),
    });
    case "t3 trigger": {
      const profile = args.text("profile");
      const provider = args.text("provider");
      const instanceId = args.text("instance-id");
      const model = args.text("model");
      const effort = args.text("effort");
      const rawOptions = args.json("options");
      const inferredProvider = provider ?? instanceId ?? inferProviderFromModel(model);
      let modelSelection: Record<string, unknown> | undefined;
      if (provider !== undefined || instanceId !== undefined || model !== undefined || rawOptions !== undefined) {
        const optionList = rawOptions === undefined ? [] : normalizeT3Options(rawOptions, "options");
        if (effort !== undefined && inferredProvider) {
          const effortKey = effortOptionId(inferredProvider);
          const idx = optionList.findIndex(o => o.id === effortKey);
          if (idx >= 0) optionList[idx] = { id: effortKey, value: effort };
          else optionList.push({ id: effortKey, value: effort });
        }
        modelSelection = {
          ...(provider !== undefined ? { provider } : {}),
          ...(instanceId !== undefined ? { instanceId } : {}),
          ...(model !== undefined ? { model } : {}),
          ...(optionList.length ? { options: optionList } : (rawOptions !== undefined ? { options: [] } : {})),
        };
      }
      const forwardEffort = effort !== undefined && !(modelSelection && inferredProvider)
        ? effort
        : undefined;
      return t3Trigger({
        prompt: args.text("prompt"),
        title: args.text("title"),
        dedupKey: args.text("dedup-key"),
        cooldownSec: args.number("cooldown-sec"),
        context: args.json("context"),
        ...(profile !== undefined ? { profile } : {}),
        ...(modelSelection !== undefined ? { modelSelection } : {}),
        ...(forwardEffort !== undefined ? { effort: forwardEffort } : {}),
      });
    }
    case "t3 status": return t3Status(args.word("taskId"));
    default: return bad("Unknown quant command " + command + " " + sub);
  }
}

export function parseCliRequest(raw: string[]): ControlRequest {
  const args = new Options(raw);
  args.bool("json");
  const command = args.word("command");
  const invocation = dispatch(command, args);
  args.done();
  return invocation;
}

async function readWatchdogHealth(dir: string) {
  try {
    const raw = JSON.parse(await readFile(watchdogStatusPath(dir), "utf8")) as {
      ok?: boolean; pid?: number; checkedAt?: number; intervalSec?: number; [key: string]: unknown;
    };
    let alive = false;
    if (typeof raw.pid === "number") {
      try { process.kill(raw.pid, 0); alive = true; } catch (e) { alive = (e as NodeJS.ErrnoException).code === "EPERM"; }
    }
    const maxAge = Math.max(30_000, (raw.intervalSec ?? 10) * 3000);
    const fresh = typeof raw.checkedAt === "number" && Date.now() - raw.checkedAt <= maxAge;
    return { ...raw, ok: Boolean(raw.ok && alive && fresh), alive, fresh };
  } catch (error) {
    return { ok: false, detail: (error as Error).message };
  }
}

const help = [
  "quant [--json] <command>",
  "health | reload | kill <scope> | unkill <scope>",
  "market snapshot|klines|funding|liquidations|depth|oi|ls-ratio|taker-volume|rest",
  "accounts list|state | ledger query|pnl | state inspect",
  "strategy search|get|fork|validate|seal|tag | backtest run",
  "live start | plan start | run list|logs|start|stop",
  "trade order|cancel|cancel-all|leverage | notify send | t3 trigger|status",
].join("\n");

if (import.meta.main) {
  const json = process.argv.slice(2).some(value => value === "--json" || value === "--json=true");
  try {
    const raw = process.argv.slice(2);
    if (!raw.length || raw.includes("--help") || raw[0] === "help") {
      console.log(json ? JSON.stringify({ help }) : help);
    } else {
      const args = new Options(raw);
      args.bool("json");
      const command = args.word("command");
      let result: unknown;
      if (command === "health") {
        args.done();
        const dir = dataPath();
        const request = await controlClient("cli", dir);
        const [core, storage, watchdog] = await Promise.all([
          request(get("admin", "/v1/health", undefined, 3000)).catch(e => ({ ok: false, detail: (e as Error).message })),
          request(get("storage", "/v1/health", undefined, 3000)).catch(e => ({ ok: false, detail: (e as Error).message })),
          readWatchdogHealth(dir),
        ]);
        result = { core, storage, watchdog };
      } else {
        const invocation = dispatch(command, args);
        args.done();
        result = await (await controlClient("cli"))(invocation);
      }
      console.log(JSON.stringify(result, null, json ? 0 : 2));
    }
  } catch (error) {
    const failure = {
      code: error instanceof Fault ? error.code : "ERROR",
      message: (error as Error).message,
      details: error instanceof Fault ? error.details : undefined,
    };
    if (json) console.log(JSON.stringify({ error: failure }));
    else console.error(failure.code + " " + failure.message);
    process.exitCode = 1;
  }
}
