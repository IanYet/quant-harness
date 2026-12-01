import { randomBytes, randomUUID } from "node:crypto";
import type { Client, ServiceAuth } from "../shared/auth";
import { socketPath } from "../shared/config";
import { CONSUMER_TOPICS } from "../shared/events";
import { body, Fault, flag, handler, ID, integer, missing, queryNumber, str } from "../shared/http";
import { notification } from "../shared/notify";
import { ndjson, serveUnix } from "../shared/uds";
import type { Markets } from "./gateway";
import type { Emit } from "./event-bus";
import { CoreNotifier } from "./notify";
import { reference } from "./orders";
import { normalizeOrder } from "./risk";
import { Supervisor } from "./supervisor";
import { T3WebhookDispatcher } from "./t3-webhook";

type Source = Extract<Client, "cli" | "mcp">;
type Actor = { source: Source; actor: string; readonly: boolean };
type Operation = { operationId: string; action: string; reason?: string; target: Record<string, unknown> };

export function isReadonlyActor(actor: string, headerReadonly: string | null): boolean {
  return actor === "auto" || actor.startsWith("auto:") || headerReadonly === "1" || headerReadonly === "true" ||
    process.env.QUANT_READONLY === "1" || process.env.QUANT_READONLY === "true";
}

export class Control {
  constructor(readonly supervisor: Supervisor) {}
  private get bus() { return this.supervisor.bus; }

  audit(emit: Emit, op: Operation, identity: Actor, result: string) {
    emit("sys.operation", identity.source, {
      ...op,
      actor: identity.actor,
      source: identity.source,
      readonly: identity.readonly,
      result,
    });
  }

  assertWritable(op: Operation, actor: Actor) {
    if (!actor.readonly) return;
    this.bus.commit(emit => this.audit(emit, op, actor, "READONLY_ACTOR"));
    throw new Fault(403, "READONLY_ACTOR", "Automated/readonly actor (" + actor.actor + ") is forbidden from mutating live trading state");
  }

  async recorded<T>(op: Operation, actor: Actor, run: () => Promise<T>, alertManual = false): Promise<T> {
    try {
      const result = await run();
      this.bus.commit(emit => {
        this.audit(emit, op, actor, "executed");
        if (alertManual) {
          emit("sys.alert", "manual", {
            level: "warn",
            title: "Manual trade operation executed",
            ...op.target,
            actor: actor.actor,
            result,
            reason: op.reason,
          });
        }
      }, alertManual ? 2 : 1);
      return result;
    } catch (error) {
      this.bus.commit(emit => this.audit(emit, op, actor, error instanceof Fault ? error.code : "INTERNAL_ERROR"));
      throw error;
    }
  }
}

export async function startAdmin(
  control: Control,
  auth: ServiceAuth,
  markets: Markets,
  notifier: CoreNotifier,
  t3: T3WebhookDispatcher,
  health: () => Record<string, unknown>,
  reload: () => Promise<Record<string, unknown>>,
) {
  const supervisor = control.supervisor;
  const { config, bus, orders } = supervisor;

  return serveUnix(socketPath(config.dataDir, "admin"), handler(async (req, url) => {
    const method = req.method;
    const path = url.pathname;

    if (method === "GET" && path === "/v1/health") return health();
    if (method === "GET" && path === "/v1/market/snapshot") return markets.snapshot(url.searchParams.get("symbol") ?? config.defaultSymbol);
    if (method === "GET" && path.startsWith("/v1/market/rest/")) return markets.rest(path.slice(16), url.searchParams);

    if (path === "/v1/stream" || path === "/v1/stream/ack") {
      const consumer = auth.require(req, ["storage"]) as keyof typeof CONSUMER_TOPICS;
      if (path === "/v1/stream" && method === "GET") {
        const subscription = bus.follow({ topics: CONSUMER_TOPICS[consumer], after: queryNumber(url, "after_seq", 0) });
        return ndjson(subscription.frames, subscription.close);
      }
      if (path === "/v1/stream/ack" && method === "POST") {
        bus.ack(consumer, integer((await body(req)).throughSeq, "throughSeq"));
        return { acknowledged: true };
      }
    }

    const source = auth.require(req, ["cli", "mcp", "watchdog"]);
    if (method === "GET") {
      if (path === "/v1/accounts") {
        return [...orders.accounts.values()].map(account => ({
          accountId: account.id,
          mode: account.mode,
          ...account.config,
          ...account.healthy(),
          lease: supervisor.lease(account.mode, account.id),
          killed: orders.killed(account.id),
        }));
      }
      const account = /^\/v1\/accounts\/([A-Za-z0-9_-]+)\/state$/.exec(path);
      if (account) return (orders.accounts.get("live:" + account[1]) ?? orders.account("shadow", account[1])).view();
      if (path.startsWith("/v1/state/")) {
        const namespace = decodeURIComponent(path.slice(10));
        return supervisor.checkpoints.read(namespace) ?? missing("Checkpoint not found");
      }
      if (path === "/v1/runs") {
        return supervisor.list().filter(run =>
          (!url.searchParams.has("mode") || run.mode === url.searchParams.get("mode")) &&
          (!url.searchParams.has("runKind") || run.runKind === url.searchParams.get("runKind")) &&
          (!url.searchParams.has("status") || run.status === url.searchParams.get("status")));
      }
      if (path.startsWith("/v1/t3/tasks/")) {
        const taskId = str(path.slice(13), "taskId", ID);
        return t3.get(taskId) ?? missing("Unknown T3 dispatch task " + taskId);
      }
    }

    if (source === "watchdog") throw new Fault(403, "FORBIDDEN", "Watchdog uses its independent emergency policy");
    const input = await body(req);
    const actorName = str(input.actor ?? req.headers.get("x-quant-actor") ?? source, "actor", /^[\s\S]{1,160}$/);
    const actor: Actor = {
      source,
      actor: actorName,
      readonly: isReadonlyActor(actorName, req.headers.get("x-quant-readonly")),
    };
    const reason = input.reason === undefined ? undefined : str(input.reason, "reason", /^[\s\S]{1,1000}$/);
    const operation = (action: string, target: Record<string, unknown>): Operation => ({ action, target, operationId: randomUUID(), reason });

    // Read-only allowed actions: notify & T3 trigger.
    if (method === "POST" && path === "/v1/notify") {
      const note = notification(input);
      const actorTag = source + ":" + actor.actor;
      const enriched = {
        ...note,
        ts: Date.now(),
        footer: note.footer ?? `来源：${actor.actor === "auto" ? "自动复盘线程" : actor.actor}`,
      };
      const queued = notifier.enqueue(enriched);
      const event = bus.publish("sys.notify", actorTag, { ...enriched, actor: actor.actor, _enqueued: true });
      return Response.json({ ...queued, seq: event.seq }, { status: 202 });
    }

    if (method === "POST" && path === "/v1/t3/trigger") {
      const parsed = t3.parseInput(input, source + ":" + actor.actor);
      const result = t3.trigger(parsed);
      return Response.json(result, { status: 202 });
    }

    // All trading / lifecycle / risk / reload mutations are strictly blocked for actor === "auto" or QUANT_READONLY=1!
    const opMeta = { actor: actor.actor, reason };
    if (method === "POST" && path === "/v1/live/start") {
      const op = operation("live_start", { accountId: input.accountId, strategyId: input.strategyId });
      control.assertWritable(op, actor);
      return control.recorded(op, actor, () => supervisor.startLiveStrategy(input, opMeta));
    }

    if (method === "POST" && path === "/v1/plans/start") {
      const op = operation("plan_start", { accountId: input.accountId, mode: input.mode ?? "live", planPath: input.planPath ?? input.entryPath });
      control.assertWritable(op, actor);
      return control.recorded(op, actor, () => supervisor.startPlan(input, opMeta));
    }

    if (method === "POST" && path === "/v1/runs/start") {
      const op = operation("run_start", { mode: input.mode, entryPath: input.entryPath, strategyId: input.strategyId, draftPath: input.draftPath });
      control.assertWritable(op, actor);
      return control.recorded(op, actor, () => supervisor.start(input, opMeta));
    }

    const stop = /^\/v1\/runs\/([A-Za-z0-9_-]+)\/stop$/.exec(path);
    if (method === "POST" && stop) {
      const row = supervisor.get(stop[1]);
      const op = operation(row.mode === "live" ? "live_stop" : "run_stop", { runId: row.run_id, mode: row.mode, accountId: row.account_id ?? undefined });
      control.assertWritable(op, actor);
      return control.recorded(op, actor, () => supervisor.stop(row.run_id, undefined, false, opMeta));
    }

    const manual = /^\/v1\/accounts\/([A-Za-z0-9_-]+)\/manual-(order|orders|leverage)$/.exec(path);
    if (manual) {
      const id = manual[1];
      const account = orders.accounts.get("live:" + id) ?? orders.account("shadow", id);
      if (manual[2] === "order" && method === "POST") {
        const order = normalizeOrder(input, config.defaultSymbol, randomBytes(8).toString("hex"));
        const op = operation("manual_trade", { accountId: id, mode: account.mode, command: "submit", order });
        control.assertWritable(op, actor);
        return control.recorded(op, actor, () => orders.submit(account.mode, id, order, { source: "manual" }), true);
      }
      if (manual[2] === "order" && method === "DELETE") {
        const ref = reference(input);
        const op = operation("manual_trade", { accountId: id, mode: account.mode, command: "cancel", args: ref });
        control.assertWritable(op, actor);
        return control.recorded(op, actor, () => orders.cancel(account.mode, id, ref), true);
      }
      if (manual[2] === "orders" && method === "DELETE") {
        const args = { symbol: input.symbol, includeConditional: flag(input.includeConditional, "includeConditional") };
        const op = operation("manual_trade", { accountId: id, mode: account.mode, command: "cancel-all", args });
        control.assertWritable(op, actor);
        return control.recorded(op, actor, () => orders.cancelAll(account.mode, id, args), true);
      }
      if (manual[2] === "leverage" && method === "POST") {
        const args = { symbol: input.symbol, leverage: integer(input.leverage, "leverage", 1, account.config.risk.maxLeverage) };
        const op = operation("manual_trade", { accountId: id, mode: account.mode, command: "leverage", args });
        control.assertWritable(op, actor);
        return control.recorded(op, actor, () => orders.setLeverage(account.mode, id, args, config.defaultSymbol), true);
      }
    }

    if ((method === "POST" || method === "DELETE") && path === "/v1/risk/kill-switch") {
      const scope = str(input.scope, "scope", ID);
      const enabled = method === "POST";
      const cancel = enabled && flag(input.cancelOpenOrders, "cancelOpenOrders");
      const includeConditional = flag(input.includeConditional, "includeConditional");
      const op = operation("kill_switch", { scope, enabled, cancel, includeConditional });
      control.assertWritable(op, actor);
      if (scope !== "global" && ![...orders.accounts.values()].some(account => account.id === scope)) {
        missing("Unknown kill-switch scope");
      }
      bus.commit(emit => {
        bus.db.query("INSERT INTO kill_switches VALUES (?,?,?) ON CONFLICT(scope) DO UPDATE SET enabled=excluded.enabled,updated_at=excluded.updated_at")
          .run(scope, Number(enabled), Date.now());
        emit("sys.kill_switch", source, { scope, enabled, cancel, includeConditional, reason, actor: actor.actor });
        control.audit(emit, op, actor, enabled ? "enabled" : "disabled");
      }, 2);
      if (!cancel) return { scope, enabled };
      const cancellations = await Promise.all([...orders.accounts.values()]
        .filter(account => scope === "global" || account.id === scope)
        .map(async account => {
          try { return { accountId: account.id, ...await orders.cancelAll(account.mode, account.id, { includeConditional }) }; }
          catch (error) {
            bus.publish("sys.alert", "core", {
              level: "critical",
              title: "Kill switch cancellation incomplete",
              accountId: account.id,
              body: (error as Error).message,
            });
            return { accountId: account.id, error: (error as Error).message };
          }
        }));
      bus.commit(emit => control.audit(emit, op, actor, cancellations.some(item => "error" in item) ? "cancel_incomplete" : "cancel_complete"));
      return { scope, enabled, cancellations };
    }

    if (method === "POST" && path === "/v1/reload") {
      const op = operation("reload", {});
      control.assertWritable(op, actor);
      return control.recorded(op, actor, reload);
    }

    return missing("Unknown admin endpoint");
  }));
}
