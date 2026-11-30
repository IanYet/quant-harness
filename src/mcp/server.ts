#!/usr/bin/env bun
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import type { ControlRequest } from "../shared/control-client";
import {
  backtestRun, controlClient, killSwitch, liveStart, manualTrade, notifySend,
  planStart, runStart, runStop, strategySeal, strategyTag, t3Trigger,
} from "../shared/control-client";
import { bad, Fault, flag, oneOf, record, str } from "../shared/http";

const string = { type: "string", minLength: 1 };
const boolean = { type: "boolean" };
const positive = { type: "number", exclusiveMinimum: 0 };
const timestamp = { type: "integer", minimum: 1 };
const strings = { type: "array", items: string };
const enumOf = (...values: string[]) => ({ type: "string", enum: values });
const obj = (properties: Record<string, unknown>, required: string[] = []) =>
  ({ type: "object" as const, properties, required, additionalProperties: false });

const capabilities = obj({
  accountRead: { oneOf: [strings, { const: "*" }] },
  notify: boolean,
  agentTask: boolean,
});
const reason = { reason: string };
const tags = obj({ regime: strings, style: strings, account_fit: strings, factor: strings });
const lifecycle = enumOf("sealed", "backtested", "shadow", "live", "shelved", "deprecated");
const t3ModelOption = obj({ id: string, value: string }, ["id", "value"]);
const t3ModelSelection = obj({
  provider: string,
  instanceId: string,
  model: string,
  options: {
    oneOf: [
      { type: "array", items: t3ModelOption },
      { type: "object", additionalProperties: { type: "string" } },
    ],
  },
}, ["model"]);

export const tools = [
  {
    name: "live_start",
    description: "Start or atomically replace a sealed long-term strategy on a live subaccount.",
    inputSchema: obj({
      accountId: string,
      strategyId: string,
      handoverOrders: enumOf("adopt", "cancel_open"),
      includeConditional: boolean,
      resetState: boolean,
      capabilities,
      ...reason,
    }, ["accountId", "strategyId"]),
  },
  {
    name: "plan_start",
    description: "Start a tactical single-file execution plan directly on a live or shadow subaccount (immutable runtime snapshot, no strategy registry pollution, no backtest required).",
    inputSchema: obj({
      accountId: string,
      planPath: string,
      mode: enumOf("live", "shadow"),
      handoverOrders: enumOf("adopt", "cancel_open"),
      includeConditional: boolean,
      resetState: boolean,
      persistent: boolean,
      marketSource: enumOf("testnet", "mainnet"),
      capabilities,
      ...reason,
    }, ["accountId", "planPath"]),
  },
  {
    name: "trade_manual",
    description: "Execute one authorized manual trade operation (order, cancel, cancel-all, leverage) through minimalist hard risk checks and audit.",
    inputSchema: obj({
      accountId: string,
      operation: enumOf("order", "cancel", "cancel-all", "leverage"),
      action: enumOf("openLong", "closeLong", "openShort", "closeShort"),
      symbol: string,
      params: obj({
        type: enumOf("MARKET", "LIMIT", "STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT", "TRAILING_STOP_MARKET"),
        qty: positive,
        closePosition: boolean,
        clientOrderId: { type: "string", pattern: "^[A-Za-z0-9_-]{1,16}$" },
        symbol: string,
        price: positive,
        triggerPrice: positive,
        timeInForce: enumOf("GTC", "IOC", "FOK", "GTX"),
        workingType: enumOf("MARK_PRICE", "CONTRACT_PRICE"),
        callbackRate: positive,
        activationPrice: positive,
        priceProtect: boolean,
        protection: enumOf("take_profit", "stop_loss"),
      }, ["type", "clientOrderId"]),
      orderId: string,
      algoId: string,
      clientOrderId: string,
      includeConditional: boolean,
      leverage: { type: "integer", minimum: 1 },
      ...reason,
    }, ["accountId", "operation"]),
  },
  {
    name: "runs_start",
    description: "Start a parallel non-trading watcher or a shadow strategy run on Binance Demo/Testnet.",
    inputSchema: obj({
      mode: enumOf("watcher", "shadow"),
      entryPath: string,
      strategyId: string,
      draftPath: string,
      accountId: string,
      marketSource: enumOf("testnet", "mainnet"),
      persistent: boolean,
      stateName: string,
      capabilities,
      ...reason,
    }, ["mode"]),
  },
  {
    name: "runs_stop",
    description: "Stop a running strategy, plan, or watcher using ownership-aware order cleanup (preserving protective SL/TP by default).",
    inputSchema: obj({ runId: string, ...reason }, ["runId"]),
  },
  {
    name: "strategies_seal",
    description: "Validate, pin @quant/tools SDK, and seal a long-term strategy draft as immutable 0444 version (backtest optional).",
    inputSchema: obj({
      draftPath: string,
      family: string,
      summary: string,
      parentId: string,
      tags,
      lifecycle,
    }, ["draftPath", "family", "summary"]),
  },
  {
    name: "strategies_tag",
    description: "Update five-dimensional tags, lifecycle, or review notes on a sealed strategy.",
    inputSchema: obj({
      strategyId: string,
      tags,
      lifecycle,
      note: string,
      author: enumOf("user", "human", "cron_review", "script_triggered", "auto"),
    }, ["strategyId"]),
  },
  {
    name: "backtest_run",
    description: "Optional in-process same-code historical replay of a draft or sealed strategy on mainnet history.",
    inputSchema: obj({
      strategyId: string,
      draftPath: string,
      symbols: strings,
      start: timestamp,
      end: timestamp,
      timeoutSec: positive,
      params: { type: "object" },
    }, ["start", "end"]),
  },
  {
    name: "risk_kill_switch",
    description: "Enable or clear a global or per-account Kill Switch with optional open-order cancellation.",
    inputSchema: obj({
      scope: string,
      enabled: boolean,
      cancelOpenOrders: boolean,
      includeConditional: boolean,
      ...reason,
    }, ["scope", "enabled"]),
  },
  {
    name: "notify_send",
    description: "Send a one-way priority notification (critical > warn > info) with deduplication to Feishu/Telegram.",
    inputSchema: obj({
      level: enumOf("info", "warn", "critical"),
      title: string,
      body: string,
      dedupKey: string,
      cooldownSec: { type: "integer", minimum: 0 },
    }, ["level", "title", "body"]),
  },
  {
    name: "t3_trigger",
    description: "Trigger a new read-only visible T3 Code thread via signed T3 Webhook with optional model routing (profile or modelSelection), cooldown, and daily cap guardrails.",
    inputSchema: obj({
      prompt: string,
      dedupKey: string,
      title: string,
      cooldownSec: { type: "integer", minimum: 0 },
      context: { type: "object" },
      profile: string,
      modelSelection: t3ModelSelection,
    }, ["prompt", "dedupKey"]),
  },
];

export function requestFor(name: string, v: Record<string, unknown>): ControlRequest {
  switch (name) {
    case "live_start": return liveStart(v);
    case "plan_start": return planStart(v);
    case "trade_manual": return manualTrade(str(v.accountId, "accountId"),
      oneOf(v.operation, "operation", ["order", "cancel", "cancel-all", "leverage"]), v);
    case "runs_start": return runStart(v);
    case "runs_stop": return runStop(str(v.runId, "runId"), v);
    case "strategies_seal": return strategySeal(v);
    case "strategies_tag": return strategyTag(str(v.strategyId, "strategyId"), v);
    case "backtest_run": return backtestRun(v);
    case "risk_kill_switch": return killSwitch(flag(v.enabled, "enabled"), v);
    case "notify_send": return notifySend(v);
    case "t3_trigger": return t3Trigger(v);
    default: return bad("Unknown MCP tool");
  }
}

if (import.meta.main) {
  const server = new Server({ name: "quant-harness", version: "2.0.0" }, { capabilities: { tools: {} } });
  server.setRequestHandler(ListToolsRequestSchema, async () => ({ tools }));
  let client: Awaited<ReturnType<typeof controlClient>> | undefined;
  server.setRequestHandler(CallToolRequestSchema, async request => {
    try {
      const args = record(request.params.arguments ?? {});
      const schema = tools.find(tool => tool.name === request.params.name)?.inputSchema ?? bad("Unknown MCP tool");
      if (schema.required.some(name => !Object.hasOwn(args, name))) bad("Missing required MCP argument");
      if (Object.keys(args).some(name => !Object.hasOwn(schema.properties, name))) bad("Unknown MCP argument");
      client ??= await controlClient("mcp");
      const result = await client(requestFor(request.params.name, args));
      return { content: [{ type: "text", text: JSON.stringify(result) }] };
    } catch (error) {
      const fault = error instanceof Fault
        ? { code: error.code, message: error.message, details: error.details }
        : { code: "ERROR", message: (error as Error).message };
      return { isError: true, content: [{ type: "text", text: JSON.stringify({ error: fault }) }] };
    }
  });
  await server.connect(new StdioServerTransport());
}
