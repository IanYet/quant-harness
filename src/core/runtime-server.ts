import type { AccountMode } from "../shared/config";
import { socketPath } from "../shared/config";
import { MARKET_TOPICS, TRADING_TOPICS } from "../shared/events";
import type { BusEvent } from "../shared/events";
import { bad, body, Fault, handler, ID, missing, oneOf, queryFlag, queryNumber, str } from "../shared/http";
import { notification } from "../shared/notify";
import { ndjson, serveUnix } from "../shared/uds";
import type { Markets } from "./gateway";
import { legs } from "./gateway";
import { orderTopic } from "./orders";
import { normalizeOrder } from "./risk";
import { Supervisor } from "./supervisor";
import type { Session } from "./supervisor";
import { T3WebhookDispatcher } from "./t3-webhook";

const forbidden = (msg: string): never => { throw new Fault(403, "FORBIDDEN", msg); };

/** Serves recent fills directly from quant-core's local core.db without calling storage.sock! */
export function localFills(supervisor: Supervisor, mode: AccountMode, accountId: string, url: URL) {
  const after = queryNumber(url, "after_seq", 0);
  const through = queryNumber(url, "through_seq", supervisor.bus.watermark);
  const symbol = url.searchParams.get("symbol");
  if (after > through) bad("after_seq exceeds through_seq");
  const topic = orderTopic(mode, "fill");
  const group = new Map<string, BusEvent>();

  const rows = supervisor.bus.db.query<{ symbol: string; trade_id: string; event_seq: number; payload_json: string; ts: number }, [string, string, number, number, string | null, string | null]>(
    "SELECT symbol,trade_id,event_seq,payload_json,ts FROM recent_fills " +
    "WHERE mode=? AND account_id=? AND event_seq>? AND event_seq<=? AND (? IS NULL OR symbol=?) ORDER BY event_seq ASC LIMIT 10000",
  ).all(mode, accountId, after, through, symbol, symbol);

  for (const row of rows) {
    group.set(row.symbol + ":" + row.trade_id, {
      seq: row.event_seq,
      ts: row.ts,
      topic,
      source: "account:" + accountId,
      payload: JSON.parse(row.payload_json) as Record<string, unknown>,
    });
  }

  let cursor = after;
  for (;;) {
    const page = supervisor.bus.replay(topic, cursor, through);
    if (!page.length) break;
    for (const event of page) {
      const p = event.payload;
      if (p.accountId !== accountId || (symbol && p.symbol !== symbol)) continue;
      const key = p.symbol + ":" + p.tradeId;
      if (!group.has(key)) group.set(key, event);
    }
    cursor = page[page.length - 1].seq;
    if (page.length < 1000) break;
  }
  return [...group.values()].sort((a, b) => a.seq - b.seq).slice(0, 10_000);
}

export async function startRuntime(supervisor: Supervisor, markets: Markets, t3: T3WebhookDispatcher) {
  const { config, bus, orders } = supervisor;
  const usage = new Map<string, { minuteAt: number; notices: number }>();

  function useNotice(runId: string) {
    const now = Date.now();
    const item = usage.get(runId) ?? { minuteAt: now, notices: 0 };
    if (now - item.minuteAt >= 60_000) { item.minuteAt = now; item.notices = 0; }
    usage.set(runId, item);
    if (item.notices >= 10) throw new Fault(429, "RATE_LIMITED", "Run exceeds its notification rate");
    item.notices++;
  }

  const cleanup = setInterval(() => {
    const active = new Set([...supervisor.sessions.values()].map(session => session.runId));
    for (const runId of usage.keys()) if (!active.has(runId)) usage.delete(runId);
  }, 60_000);
  cleanup.unref();

  const accountAllowed = (session: Session, id: string) =>
    session.mode === "watcher" && (session.caps.accountRead === "*" || session.caps.accountRead?.includes(id));

  return serveUnix(socketPath(config.dataDir, "runtime"), handler(async (req, url) => {
    const { pathname: path } = url;
    const method = req.method;
    const header = req.headers.get("authorization");
    const session = header?.startsWith("Bearer ") ? supervisor.sessions.get(header.slice(7)) : undefined;
    if (header && !session) throw new Fault(401, "UNAUTHORIZED", "Invalid run token");

    const defaultEnv = session?.mode === "shadow" ? session.marketSource : "mainnet";

    if (method === "GET" && path === "/v1/market/snapshot") {
      const env = oneOf(url.searchParams.get("env") ?? defaultEnv, "environment", ["mainnet", "testnet"]);
      if (env === "testnet" && session?.mode !== "shadow") forbidden("Only shadow runs may inspect Demo market snapshots");
      return markets.snapshot(url.searchParams.get("symbol") ?? config.defaultSymbol, env);
    }
    if (method === "GET" && path.startsWith("/v1/market/rest/")) {
      return markets.rest(path.slice(16), url.searchParams, defaultEnv);
    }

    if (!session) throw new Fault(401, "UNAUTHORIZED", "A run token is required");
    const row = supervisor.guard(session, false);

    if (method === "POST" && path === "/v1/session/ready") return supervisor.ready(session);
    if (method === "GET" && path === "/v1/handover") {
      const h = supervisor.handover(row);
      return h ? { handoverId: h.handoverId, action: h.action, orders: h.orders } : null;
    }
    if (method === "POST" && path === "/v1/handover/complete") return supervisor.completeHandover(session, await body(req));
    if (method === "POST" && path === "/v1/run/complete") return supervisor.markCompleted(session, await body(req));
    if (method === "GET" && path === "/v1/state") return supervisor.checkpoints.read(session.namespace);
    if (method === "PUT" && path === "/v1/state") return supervisor.save(session, await body(req));

    if (method === "GET" && path === "/v1/stream") {
      const topics = (url.searchParams.get("topics") ?? "").split(",").filter(Boolean);
      if (!topics.length || topics.length > 32) bad("Specify event topics");
      const accounts = url.searchParams.get("accounts")?.split(",");
      if (accounts && session.mode === "watcher" && accounts.some(id => id !== "*" && !accountAllowed(session, id))) {
        forbidden("Account is outside the watcher's read scope");
      }
      for (const topic of topics) {
        if ((MARKET_TOPICS as readonly string[]).includes(topic) || topic === "sys.handover") continue;
        const [group, event] = topic.split(".");
        if (!(TRADING_TOPICS as readonly string[]).includes(event) || topic !== group + "." + event) forbidden("Topic is not available");
        const accountRead = session.caps.accountRead;
        if (session.mode === "watcher") {
          if (group !== "trade" || !(accountRead === "*" || accountRead?.length)) forbidden("Watcher has no account topic access");
        } else if (group !== (session.mode === "shadow" ? "shadow" : "trade")) {
          forbidden("Cannot observe another account mode");
        }
      }
      const symbols = url.searchParams.get("symbols")?.split(",");
      const intervals = url.searchParams.get("intervals")?.split(",");
      const expectedMarketSource = "binance." + defaultEnv;
      const subscription = bus.follow({
        topics,
        after: url.searchParams.has("after_seq") ? queryNumber(url, "after_seq", 0) : undefined,
        filter(event) {
          const p = event.payload;
          if (event.topic === "sys.handover") return p.runId === session.runId;
          if (!supervisor.sessions.has(session.token)) return false;
          if (event.topic.startsWith("market.") && event.source !== expectedMarketSource) return false;
          if (event.topic.startsWith("trade.") || event.topic.startsWith("shadow.")) {
            const id = String(p.accountId);
            if (session.mode === "watcher" ? !accountAllowed(session, id) : id !== session.accountId) return false;
            if (accounts && !accounts.includes("*") && !accounts.includes(id)) return false;
          }
          return (!symbols || p.symbol === undefined || symbols.includes(String(p.symbol))) &&
            (!intervals || p.interval === undefined || intervals.includes(String(p.interval)));
        },
      });
      return ndjson(subscription.frames, subscription.close);
    }

    if (method === "GET" && path === "/v1/accounts") {
      if (session.mode !== "watcher" || !session.caps.accountRead ||
          (Array.isArray(session.caps.accountRead) && !session.caps.accountRead.length)) {
        forbidden("Account observation requires accountRead");
      }
      return [...orders.accounts.values()]
        .filter(account => account.mode === "live" && accountAllowed(session, account.id))
        .map(account => ({
          accountId: account.id,
          mode: account.mode,
          allowedSymbols: account.config.allowedSymbols,
          ...account.healthy(),
          lease: supervisor.lease(account.mode, account.id),
        }));
    }

    const accountPath = /^\/v1\/accounts\/([A-Za-z0-9_-]+)\/(state|fills)$/.exec(path);
    if (method === "GET" && accountPath) {
      const [, id, operation] = accountPath;
      if (!accountAllowed(session, id)) forbidden("Account is outside the watcher's read scope");
      const account = orders.account("live", id);
      return operation === "state" ? account.view() : localFills(supervisor, "live", id, url);
    }

    if (path.startsWith("/v1/trade/")) {
      if (session.mode === "watcher" || !session.accountId) return forbidden("Watchers cannot access trade endpoints");
      const { mode, accountId } = session;
      const account = orders.account(mode, accountId);
      const symbol = url.searchParams.get("symbol") ?? config.defaultSymbol;
      const guard = () => supervisor.guard(session);
      if (method === "GET") {
        if (path === "/v1/trade/order") {
          return orders.status(mode, accountId, symbol, session.runId, str(url.searchParams.get("clientOrderId"), "clientOrderId"));
        }
        if (path === "/v1/trade/fills") return localFills(supervisor, mode, accountId, url);
        const view = account.view();
        if (path === "/v1/trade/account") {
          const { walletBalance, availableBalance, unrealizedPnl, marginType, positionMode, leverages, balances } = view;
          return { walletBalance, availableBalance, unrealizedPnl, marginType, positionMode, leverages, balances };
        }
        if (path === "/v1/trade/positions") return symbol === "*" ? view.positions : legs(view.positions, symbol, view.leverages[symbol]);
        if (path === "/v1/trade/open-orders") {
          const conditional = queryFlag(url, "includeConditional", true);
          return view.openOrders.filter(order => (conditional || order.kind === "STANDARD") &&
            (!url.searchParams.has("symbol") || order.symbol === symbol));
        }
      }
      if (method === "POST" && path === "/v1/trade/order") {
        return orders.submit(
          mode,
          accountId,
          normalizeOrder(await body(req), config.defaultSymbol),
          {
            source: "strategy",
            runId: session.runId,
            epoch: session.epoch,
            strategyId: (JSON.parse(row.target_json) as { strategyId?: string }).strategyId,
          },
          guard,
        );
      }
      if (method === "DELETE" && path === "/v1/trade/order") return orders.cancel(mode, accountId, await body(req), guard);
      if (method === "DELETE" && path === "/v1/trade/orders") return orders.cancelAll(mode, accountId, await body(req), guard);
      if (method === "POST" && path === "/v1/trade/leverage") return orders.setLeverage(mode, accountId, await body(req), config.defaultSymbol, guard);
    }

    if (method === "POST" && path === "/v1/notify") {
      const note = notification(await body(req));
      supervisor.guard(session);
      if (session.caps.notify === false) forbidden("Run cannot send notifications");
      useNotice(session.runId);
      const event = bus.publish("sys.notify", "run:" + session.runId, { ...note, runId: session.runId, accountId: session.accountId });
      return Response.json({ queued: true, seq: event.seq }, { status: 202 });
    }

    if (path.startsWith("/v1/agents/tasks")) {
      if (session.caps.agentTask === false) forbidden("Run cannot trigger T3 agent tasks");
      if (method === "POST" && path === "/v1/agents/tasks") {
        const input = await body(req);
        supervisor.guard(session);
        const parsed = t3.parseInput(input, session.namespace, session.runId);
        const result = t3.trigger(parsed);
        return Response.json(result, { status: 202 });
      }
      if (method === "GET" && path.startsWith("/v1/agents/tasks/")) {
        const taskId = str(path.slice(17), "taskId", ID);
        const found = t3.get(taskId, session.runId);
        if (!found) forbidden("Task is outside this run");
        return found;
      }
    }

    return missing("Unknown runtime endpoint");
  }));
}
