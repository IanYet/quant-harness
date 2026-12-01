import { randomBytes, randomUUID } from "node:crypto";
import { readFile, readdir } from "node:fs/promises";
import { basename, join } from "node:path";
import type { CheckpointEnvelope, OpenOrder, OrderRef, StopDecision, WatcherCapabilities } from "@quant/tools";
import type { AccountMode, HarnessConfig, MarketSource, RunKind, RunMode } from "../shared/config";
import { socketPath } from "../shared/config";
import { capabilities } from "../shared/capabilities";
import { bad, Fault, flag, ID, missing, oneOf, record, str } from "../shared/http";
import { LogStore } from "../shared/log-store";
import {
  artifactPathFor, buildManagedScript, loadSealedStrategy, verifyImmutableFile,
  type Artifact,
} from "../shared/script-builder";
import { Checkpoints } from "./checkpoint";
import type { Emit } from "./event-bus";
import { EventBus } from "./event-bus";
import { accountKey, legs } from "./gateway";
import type { ExchangeAccount } from "./gateway";
import { Orders, protective, reference, selection } from "./orders";
import type { Intent } from "./orders";
import type { NormalizedOrder } from "./risk";

type RunStatus = "starting" | "active" | "handover" | "stopped" | "completed" | "failed" | "interrupted";
type Target = { strategyId?: string; entryPath?: string; draftPath?: string; planPath?: string; planName?: string };
type RunSpec = Target & {
  mode: RunMode;
  runKind: RunKind;
  capabilities: WatcherCapabilities;
  stateName?: string;
  marketSource: MarketSource;
  persistent: boolean;
};

export interface RunRow {
  run_id: string;
  pid: number | null;
  mode: RunMode;
  run_kind: RunKind;
  account_id: string | null;
  epoch: number;
  target_json: string;
  code_hash: string;
  source_hash: string | null;
  artifact_path: string;
  capabilities_json: string;
  namespace: string;
  state_name: string | null;
  market_source: MarketSource;
  persistent: number;
  status: RunStatus;
  log_path: string | null;
  completion_summary_json: string | null;
  restart_count: number;
  started_at: number;
  ended_at: number | null;
}

type OperationMeta = { actor?: string; reason?: string };
type LaunchMeta = OperationMeta & { replacedRunId?: string; replacedTarget?: string };

function targetName(target: Target): string | undefined {
  return target.strategyId ?? target.planName ?? target.draftPath ?? target.entryPath ?? target.planPath;
}

type Next = {
  spec: RunSpec;
  artifact: Artifact;
  resetState: boolean;
  includeConditional: boolean;
  policy: "adopt" | "cancel_open";
  actor?: string;
  reason?: string;
};

type Handover = {
  handoverId: string;
  action: "stop" | "replace" | "shutdown";
  runId: string;
  orders: OpenOrder[];
  deadline: number;
  next?: Next;
  complete?: boolean;
  decision?: StopDecision;
  interrupted?: boolean;
  actor?: string;
  reason?: string;
};

type Lease = { mode: AccountMode; account_id: string; run_id: string; epoch: number; status: RunStatus; handover_json: string | null };
type Child = ReturnType<typeof Bun.spawn<"ignore", "pipe", "pipe">>;
export type Session = {
  token: string;
  runId: string;
  mode: RunMode;
  runKind: RunKind;
  accountId?: string;
  epoch: number;
  caps: WatcherCapabilities;
  namespace: string;
  marketSource: MarketSource;
};

const running: RunStatus[] = ["starting", "active", "handover"];
const CRASH_BACKOFF_MS = [2_000, 5_000, 15_000, 30_000, 60_000] as const;
const HEALTHY_RESET_MS = 5 * 60_000;

function orderIdentity(order: OpenOrder) {
  return order.symbol + ":" + order.kind + ":" + (order.kind === "STANDARD" ? order.exchangeOrderId : order.algoId);
}

export function planCancel(
  owned: { order: OpenOrder; intent: Pick<Intent, "request_json"> }[],
  state: ReturnType<ExchangeAccount["view"]>,
  next?: Pick<Next, "policy" | "includeConditional">,
  decision?: StopDecision,
) {
  const orders = owned.map(item => item.order);
  const chosen = (refs?: OrderRef[]) => new Set((refs ?? []).flatMap(ref => selection(orders, ref)).map(orderIdentity));
  const keep = chosen(decision?.retain);
  const cancel = chosen(decision?.cancel);
  return owned.filter(({ order, intent }) => {
    if (next) return next.policy === "cancel_open" && (order.kind === "STANDARD" || next.includeConditional);
    const id = orderIdentity(order);
    if (cancel.has(id)) return true;
    if (keep.has(id)) return false;
    const parsed = JSON.parse(intent.request_json) as NormalizedOrder;
    const legSide = order.positionSide === "LONG" || order.positionSide === "SHORT" ? order.positionSide : parsed.positionSide;
    const leg = legs(state.positions, order.symbol)[legSide === "LONG" ? "long" : "short"];
    return leg.qty <= 0 || !protective(order, parsed);
  }).map(item => item.order);
}

export class Supervisor {
  readonly sessions = new Map<string, Session>();
  readonly logs: LogStore;
  private readonly children = new Map<string, Child>();
  private readonly inflight = new Set<string>();
  private readonly retryAt = new Map<string, number>();
  private readonly spawnedAt = new Map<string, number>();
  private readonly shutdownHandovers = new Map<string, Handover>();
  private readonly launchMeta = new Map<string, LaunchMeta>();
  private readonly resumedRuns = new Set<string>();
  private stopping = false;
  readonly maxRestarts: number;
  private readonly backoffMs: readonly number[];

  constructor(
    readonly config: HarnessConfig,
    readonly bus: EventBus,
    readonly orders: Orders,
    readonly checkpoints: Checkpoints,
    opts: { maxRestarts?: number; backoffMs?: readonly number[]; sdkDir?: string } = {},
  ) {
    this.logs = new LogStore(join(config.dataDir, "logs"));
    this.maxRestarts = opts.maxRestarts ?? 5;
    this.backoffMs = opts.backoffMs ?? CRASH_BACKOFF_MS;
    this.sdkDir = opts.sdkDir;
  }

  private readonly sdkDir?: string;

  list() {
    const rows = this.bus.db.query<RunRow, []>(
      "SELECT * FROM active_runs ORDER BY status IN ('active','handover','starting') DESC,started_at DESC LIMIT 500",
    ).all();
    return rows.map(row => this.summary(row));
  }

  health() {
    return this.activeRows().map(row => ({
      runId: row.run_id,
      mode: row.mode,
      runKind: row.run_kind,
      accountId: row.account_id,
      status: row.status,
      pid: row.pid,
      alive: this.children.has(row.run_id),
      restartCount: row.restart_count,
      startedAt: row.started_at,
      persistent: !!row.persistent,
    }));
  }

  private activeRows() {
    return this.bus.db.query<RunRow, []>("SELECT * FROM active_runs WHERE status IN ('active','handover','starting')").all();
  }

  get(runId: string) {
    return this.bus.db.query<RunRow, [string]>("SELECT * FROM active_runs WHERE run_id=?").get(runId) ?? missing("Unknown run " + runId);
  }

  lease(mode: AccountMode, accountId: string) {
    return this.bus.db.query<Lease, [string, string]>("SELECT * FROM leases WHERE mode=? AND account_id=?").get(mode, accountId);
  }

  private summary(row: RunRow, extra?: Record<string, unknown>) {
    return {
      runId: row.run_id,
      pid: row.pid,
      mode: row.mode,
      runKind: row.run_kind,
      accountId: row.account_id,
      epoch: row.epoch,
      codeHash: row.code_hash,
      sourceHash: row.source_hash,
      target: JSON.parse(row.target_json) as Target,
      capabilities: JSON.parse(row.capabilities_json) as WatcherCapabilities,
      stateName: row.state_name,
      namespace: row.namespace,
      marketSource: row.market_source,
      persistent: !!row.persistent,
      status: row.status,
      logPath: row.log_path,
      completionSummary: row.completion_summary_json ? JSON.parse(row.completion_summary_json) : null,
      restartCount: row.restart_count,
      startedAt: row.started_at,
      endedAt: row.ended_at,
      ...extra,
    };
  }

  guard(session: Session, writing = true) {
    const row = this.get(session.runId);
    if (!running.includes(row.status) || this.sessions.get(session.token) !== session) {
      throw new Fault(409, "STALE_EPOCH", "Run is no longer active");
    }
    if (session.accountId && session.mode !== "watcher") {
      const lease = this.lease(session.mode, session.accountId);
      if (lease?.run_id !== session.runId || lease.epoch !== session.epoch) {
        throw new Fault(409, "STALE_EPOCH", "Account epoch changed");
      }
    }
    if (writing && (row.status !== "active" || this.shutdownHandovers.has(session.runId))) {
      throw new Fault(409, "STALE_EPOCH", "Run is starting or frozen");
    }
    return row;
  }

  ready(session: Session) {
    const row = this.guard(session, false);
    if (row.status === "starting") {
      const recovered = this.resumedRuns.delete(row.run_id);
      const meta = this.launchMeta.get(row.run_id);
      this.launchMeta.delete(row.run_id);
      const transition = recovered
        ? "recovered"
        : row.restart_count > 0
          ? "restarted"
          : meta?.replacedRunId
            ? "replaced"
            : "started";
      this.lifecycle(row, "active", {
        transition,
        ...(meta?.actor ? { actor: meta.actor } : {}),
        ...(meta?.reason ? { reason: meta.reason } : {}),
        ...(meta?.replacedRunId ? { replacedRunId: meta.replacedRunId } : {}),
        ...(meta?.replacedTarget ? { replacedTarget: meta.replacedTarget } : {}),
      });
    }
    return { ready: row.status !== "handover" && !this.shutdownHandovers.has(session.runId), watermark: this.bus.watermark };
  }

  private lifecycle(row: RunRow, status: RunStatus, extra?: Record<string, unknown>) {
    if (!running.includes(status)) {
      this.launchMeta.delete(row.run_id);
      this.resumedRuns.delete(row.run_id);
    }
    this.bus.commit(emit => {
      const ended = running.includes(status) ? null : Date.now();
      this.bus.db.query("UPDATE active_runs SET status=?,ended_at=? WHERE run_id=?").run(status, ended, row.run_id);
      if (row.account_id && row.mode !== "watcher") {
        const sql = running.includes(status)
          ? "UPDATE leases SET status=? WHERE mode=? AND account_id=? AND run_id=?"
          : "DELETE FROM leases WHERE ? IS NOT NULL AND mode=? AND account_id=? AND run_id=?";
        this.bus.db.query(sql).run(status, row.mode, row.account_id, row.run_id);
      }
      const updated = this.get(row.run_id);
      emit("sys.run_lifecycle", "core", this.summary(updated, extra));
    });
  }

  /** Called by managed scripts via harness.complete(summary?, opts?). Gracefully finishes and releases the account lock immediately. */
  markCompleted(session: Session, input: Record<string, unknown>) {
    const row = this.guard(session, true);
    const summaryObj = input.summary === undefined ? null : record(input.summary, "Expected completion summary object");
    const summaryJson = summaryObj ? JSON.stringify(summaryObj) : null;
    if (summaryJson && Buffer.byteLength(summaryJson) > 64 * 1024) bad("Completion summary exceeds 64 KiB");
    const notify = flag(input.notify, "notify", true);
    const level = input.level === undefined ? "info" : oneOf(input.level, "level", ["info", "warn", "critical"]);
    const title = input.title === undefined ? `Run completed (${row.run_kind})` : str(input.title, "title", /^[\s\S]{1,200}$/);

    this.launchMeta.delete(row.run_id);
    this.resumedRuns.delete(row.run_id);
    this.bus.commit(emit => {
      const now = Date.now();
      this.bus.db.query("UPDATE active_runs SET status='completed',completion_summary_json=?,ended_at=? WHERE run_id=?")
        .run(summaryJson, now, row.run_id);
      if (row.account_id && row.mode !== "watcher") {
        this.bus.db.query("DELETE FROM leases WHERE mode=? AND account_id=? AND run_id=?")
          .run(row.mode, row.account_id, row.run_id);
      }
      const updated = this.get(row.run_id);
      emit("sys.run_lifecycle", "core", this.summary(updated, {
        notifyOnComplete: notify,
        level,
        title,
        body: summaryJson ?? "Completed cleanly",
      }));
    });
    this.sessions.delete(session.token);
    return { completed: true, runId: row.run_id, accountId: row.account_id, summary: summaryObj };
  }

  private async prepareArtifact(spec: RunSpec): Promise<Artifact> {
    if (spec.strategyId !== undefined) {
      if (spec.mode === "watcher") bad("Watchers require an entry path");
      return loadSealedStrategy(this.config.dataDir, spec.strategyId);
    }
    if (spec.mode === "live" && spec.runKind === "strategy") {
      throw new Fault(422, "STRATEGY_NOT_SEALED", "Live strategy execution requires a sealed strategyId");
    }
    const sourcePath = spec.planPath ?? spec.entryPath ?? spec.draftPath;
    return buildManagedScript(this.config.dataDir, sourcePath, spec.runKind, this.sdkDir);
  }

  /** Start a non-trading watcher or a shadow strategy run. */
  async start(input: Record<string, unknown>, meta?: OperationMeta) {
    const mode = oneOf(input.mode, "mode", ["watcher", "shadow"]);
    const caps = capabilities(input.capabilities);
    const marketSource: MarketSource = mode === "shadow"
      ? oneOf(input.marketSource ?? this.config.shadowMarketSource, "marketSource", ["testnet", "mainnet"])
      : "mainnet";

    const spec: RunSpec = mode === "watcher"
      ? {
          mode,
          runKind: "watcher",
          capabilities: caps,
          marketSource,
          entryPath: str(input.entryPath, "entryPath"),
          persistent: flag(input.persistent, "persistent", true),
          stateName: input.stateName === undefined ? undefined : str(input.stateName, "stateName", ID),
        }
      : {
          mode,
          runKind: "strategy",
          capabilities: caps,
          marketSource,
          persistent: false,
          strategyId: input.strategyId === undefined ? undefined : str(input.strategyId, "strategyId"),
          draftPath: input.draftPath === undefined ? undefined : str(input.draftPath, "draftPath"),
        };

    if (mode === "shadow" && Number(!!spec.strategyId) + Number(!!spec.draftPath) !== 1) {
      bad("Specify one shadow strategyId or draftPath");
    }
    const artifact = await this.prepareArtifact(spec);
    let shadowAccount: ExchangeAccount | undefined;
    if (mode === "shadow") {
      const requestedId = input.accountId === undefined ? undefined : str(input.accountId, "accountId", ID);
      shadowAccount = requestedId
        ? this.orders.account("shadow", requestedId)
        : [...this.orders.accounts.values()].find(account => account.mode === "shadow" && account.healthy().ready && !this.lease("shadow", account.id));
      if (!shadowAccount || !shadowAccount.healthy().ready || this.lease("shadow", shadowAccount.id)) {
        throw new Fault(409, "SHADOW_LOCKED", "No reconciled free shadow account is available");
      }
    }
    const row = this.bus.commit(emit => this.insert(spec, artifact, emit, shadowAccount));
    if (meta?.actor || meta?.reason) this.launchMeta.set(row.run_id, { actor: meta.actor, reason: meta.reason });
    return this.spawn(row);
  }

  /** Start or atomically replace a sealed long-term strategy on a live account. */
  async startLiveStrategy(input: Record<string, unknown>, meta?: OperationMeta) {
    const accountId = str(input.accountId, "accountId", ID);
    const spec: RunSpec = {
      mode: "live",
      runKind: "strategy",
      strategyId: str(input.strategyId, "strategyId"),
      capabilities: capabilities(input.capabilities),
      marketSource: "mainnet",
      persistent: true,
    };
    const artifact = await this.prepareArtifact(spec);
    const plan: Next = {
      spec,
      artifact,
      resetState: flag(input.resetState, "resetState"),
      policy: oneOf(input.handoverOrders ?? "adopt", "handoverOrders", ["adopt", "cancel_open"]),
      includeConditional: flag(input.includeConditional, "includeConditional"),
      actor: meta?.actor,
      reason: meta?.reason,
    };
    return this.launchTrading("live", accountId, plan);
  }

  /** Start or atomically replace a tactical one-shot/resident plan on a live or shadow account. */
  async startPlan(input: Record<string, unknown>, meta?: OperationMeta) {
    const mode = oneOf(input.mode ?? "live", "mode", ["live", "shadow"]);
    const accountId = str(input.accountId, "accountId", ID);
    const planPath = str(input.planPath ?? input.entryPath, "planPath");
    const marketSource: MarketSource = mode === "shadow"
      ? oneOf(input.marketSource ?? this.config.shadowMarketSource, "marketSource", ["testnet", "mainnet"])
      : "mainnet";
    const spec: RunSpec = {
      mode,
      runKind: "plan",
      planPath,
      capabilities: capabilities(input.capabilities),
      marketSource,
      persistent: flag(input.persistent, "persistent", true),
    };
    const artifact = await this.prepareArtifact(spec);
    spec.planName = artifact.planName;
    const plan: Next = {
      spec,
      artifact,
      resetState: flag(input.resetState, "resetState", true),
      policy: oneOf(input.handoverOrders ?? "cancel_open", "handoverOrders", ["adopt", "cancel_open"]),
      includeConditional: flag(input.includeConditional, "includeConditional"),
      actor: meta?.actor,
      reason: meta?.reason,
    };
    return this.launchTrading(mode, accountId, plan);
  }

  private async launchTrading(mode: AccountMode, accountId: string, plan: Next) {
    const account = this.orders.account(mode, accountId);
    const old = this.lease(mode, accountId);
    if (old?.status === "handover") throw new Fault(409, "ACCOUNT_LOCKED", "Account handover is already in progress");
    await this.verifyArtifact(plan.artifact.artifactPath, plan.artifact.codeHash);
    if (old) return this.stop(old.run_id, plan, false, { actor: plan.actor, reason: plan.reason });
    if (!account.healthy().ready) throw new Fault(503, "RECONCILING", "Account is not ready");
    let checkpoint: CheckpointEnvelope<unknown> | undefined;
    const row = this.bus.commit(emit => {
      const run = this.insert(plan.spec, plan.artifact, emit, account);
      if (plan.resetState) checkpoint = this.checkpoints.stage(emit, run.namespace, run.epoch, accountId, {}, 1);
      return run;
    }, plan.resetState ? 2 : 1);
    if (plan.actor || plan.reason) this.launchMeta.set(row.run_id, { actor: plan.actor, reason: plan.reason });
    if (checkpoint) this.checkpoints.remember(checkpoint);
    return this.spawn(row);
  }

  private insert(spec: RunSpec, artifact: Artifact, emit: Emit, account?: ExchangeAccount, previous?: string) {
    const db = this.bus.db;
    if (account && this.lease(account.mode, account.id) && !previous) {
      throw new Fault(409, "ACCOUNT_LOCKED", "Account already has an active trading run");
    }
    const id = randomUUID();
    const namespace = spec.mode === "live"
      ? (spec.runKind === "plan" ? `plan:${account!.id}:${id}` : `account:${account!.id}`)
      : spec.mode === "shadow"
        ? `shadow:${id}`
        : `watcher:${spec.stateName ?? id}`;

    for (const run of this.activeRows()) {
      if (run.run_id === previous) continue;
      if (namespace === run.namespace) throw new Fault(409, "STATE_LOCKED", "Another run uses this state namespace");
    }

    const epoch = account ? db.query<{ epoch: number }, [string, string]>(
      "SELECT COALESCE(MAX(epoch),0)+1 AS epoch FROM active_runs WHERE mode=? AND account_id=?",
    ).get(account.mode, account.id)!.epoch : 0;

    const target: Target = {
      strategyId: spec.strategyId,
      entryPath: spec.entryPath,
      draftPath: spec.draftPath,
      planPath: spec.planPath,
      planName: spec.planName,
    };
    const safeName = basename(spec.strategyId ?? spec.planName ?? spec.draftPath ?? spec.entryPath ?? id)
      .replace(/[^A-Za-z0-9_-]/g, "-").slice(0, 64) || "run";
    const logPath = this.logs.relativePath(spec.mode, safeName, id);
    const now = Date.now();

    db.query(
      "INSERT INTO active_runs(run_id,pid,mode,run_kind,account_id,epoch,target_json,code_hash,source_hash,artifact_path," +
      "capabilities_json,namespace,state_name,market_source,persistent,status,log_path,completion_summary_json,restart_count,started_at,ended_at) " +
      "VALUES (?,NULL,?,?,?,?,?,?,?,?,?,?,?,?,?,'starting',?,NULL,0,?,NULL)",
    ).run(
      id, spec.mode, spec.runKind, account?.id ?? null, epoch, JSON.stringify(target),
      artifact.codeHash, artifact.sourceHash, artifact.artifactPath,
      JSON.stringify(spec.capabilities), namespace, spec.stateName ?? null,
      spec.marketSource, Number(spec.persistent), logPath, now,
    );
    if (account) {
      db.query(
        "INSERT INTO leases VALUES (?,?,?,?,'starting',NULL) ON CONFLICT(mode,account_id) DO UPDATE SET " +
        "run_id=excluded.run_id,epoch=excluded.epoch,status='starting',handover_json=NULL",
      ).run(account.mode, account.id, id, epoch);
    }
    const row = this.get(id);
    emit("sys.run_lifecycle", "core", this.summary(row, {
      // Include immutable source snapshot on plan launch so ledger archives it directly.
      ...(spec.runKind === "plan" && artifact.sourceCode ? { sourceCode: artifact.sourceCode } : {}),
    }));
    return row;
  }

  private async verifyArtifact(path: string, hash: string) {
    if (path !== artifactPathFor(this.config.dataDir, hash)) {
      throw new Fault(422, "HASH_MISMATCH", "Artifact path mismatch");
    }
    await verifyImmutableFile(path, hash);
  }

  private async spawn(row: RunRow) {
    if (this.stopping) throw new Fault(503, "UNAVAILABLE", "Core is stopping");
    if (this.children.has(row.run_id)) return this.summary(this.get(row.run_id));
    await this.verifyArtifact(row.artifact_path, row.code_hash);
    if (this.get(row.run_id).status !== "starting") throw new Fault(409, "STALE_EPOCH", "Run was stopped before spawn");

    const token = randomBytes(32).toString("hex");
    const caps = JSON.parse(row.capabilities_json) as WatcherCapabilities;
    const session: Session = {
      token,
      runId: row.run_id,
      mode: row.mode,
      runKind: row.run_kind,
      accountId: row.account_id ?? undefined,
      epoch: row.epoch,
      caps,
      namespace: row.namespace,
      marketSource: row.market_source,
    };
    this.sessions.set(token, session);

    let child: Child;
    try {
      child = Bun.spawn([process.execPath, "--no-env-file", "run", row.artifact_path], {
        cwd: this.config.dataDir,
        stdin: "ignore",
        stdout: "pipe",
        stderr: "pipe",
        env: {
          QUANT_SOCKET: socketPath(this.config.dataDir, "runtime"),
          QUANT_STORAGE_SOCKET: socketPath(this.config.dataDir, "storage"),
          QUANT_TOKEN: token,
          QUANT_MODE: row.mode,
          QUANT_RUN_KIND: row.run_kind,
          QUANT_RUN_ID: row.run_id,
          QUANT_CAPABILITIES: row.capabilities_json,
          ...(row.account_id ? { QUANT_ACCOUNT: row.account_id, QUANT_EPOCH: String(row.epoch) } : {}),
          ...(row.state_name ? { QUANT_STATE_NAME: row.state_name } : {}),
        },
      });
    } catch (error) {
      this.sessions.delete(token);
      throw error;
    }

    this.children.set(row.run_id, child);
    this.spawnedAt.set(row.run_id, Date.now());
    this.bus.db.query("UPDATE active_runs SET pid=? WHERE run_id=?").run(child.pid, row.run_id);

    const startup = setTimeout(() => {
      if (this.get(row.run_id).status === "starting") child.kill("SIGKILL");
    }, 70_000);
    void this.pipeLogs(row, child.stdout, "stdout");
    void this.pipeLogs(row, child.stderr, "stderr");

    void child.exited.then(exitCode => {
      clearTimeout(startup);
      this.children.delete(row.run_id);
      this.sessions.delete(token);
      this.bus.db.query("UPDATE active_runs SET pid=NULL WHERE run_id=?").run(row.run_id);
      this.handleExit(row.run_id, exitCode);
    }).catch(error => this.report(row.run_id, error));

    return this.summary(this.get(row.run_id));
  }

  /** Crash backoff + circuit breaker + immediate critical alert handling. */
  private handleExit(runId: string, exitCode: number) {
    const current = this.get(runId);
    if (this.stopping || current.status === "handover" || current.status === "completed" || current.status === "stopped" || current.status === "failed") {
      return;
    }

    // One-shot non-persistent plan or watcher exiting cleanly with code 0 marks completed/stopped.
    if (!current.persistent && exitCode === 0) {
      this.lifecycle(current, current.run_kind === "plan" ? "completed" : "stopped");
      return;
    }

    // Persistent runs (live strategy, persistent plan, persistent watcher) use exponential backoff + maxRestarts breaker.
    if (current.persistent) {
      const aliveFor = Date.now() - (this.spawnedAt.get(runId) ?? 0);
      const nextCount = aliveFor >= HEALTHY_RESET_MS ? 1 : current.restart_count + 1;
      this.bus.db.query("UPDATE active_runs SET restart_count=? WHERE run_id=?").run(nextCount, runId);

      if (nextCount > this.maxRestarts) {
        this.lifecycle(this.get(runId), "failed");
        this.bus.publish("sys.alert", "core", {
          level: "critical",
          title: "Managed run restart breaker tripped",
          runId,
          mode: current.mode,
          runKind: current.run_kind,
          accountId: current.account_id,
          exitCode,
          restarts: nextCount,
          maxRestarts: this.maxRestarts,
          body: `Run ${runId} (${current.run_kind}) crashed ${nextCount} times (limit ${this.maxRestarts}); stopped retrying and released lease.`,
        });
        return;
      }

      const delay = this.backoffMs[Math.min(nextCount - 1, this.backoffMs.length - 1)];
      this.lifecycle(this.get(runId), "starting");
      this.retryAt.set(runId, Date.now() + delay);
      this.bus.publish("sys.alert", "core", {
        level: "critical",
        title: "Managed run crashed — scheduling backoff restart",
        runId,
        mode: current.mode,
        runKind: current.run_kind,
        accountId: current.account_id,
        exitCode,
        restarts: nextCount,
        maxRestarts: this.maxRestarts,
        backoffMs: delay,
        body: `Run ${runId} exited with code ${exitCode} (attempt ${nextCount}/${this.maxRestarts}); restarting in ${Math.round(delay / 1000)}s.`,
      });
      return;
    }

    if (current.mode === "shadow") {
      void this.stop(runId, undefined, true).catch(error => this.report(runId, error));
      return;
    }
    this.lifecycle(current, exitCode === 0 ? "stopped" : "failed");
  }

  private async pipeLogs(row: RunRow, stream: ReadableStream<Uint8Array>, channel: string) {
    try {
      const target = JSON.parse(row.target_json) as Target;
      const name = basename(target.strategyId ?? target.planName ?? target.draftPath ?? target.entryPath ?? row.run_id)
        .replace(/[^A-Za-z0-9_-]/g, "-").slice(0, 64) || "run";
      const reader = stream.getReader();
      const decoder = new TextDecoder();
      let partial = "";
      for (;;) {
        const chunk = await reader.read();
        partial += decoder.decode(chunk.value, { stream: !chunk.done });
        const last = partial.lastIndexOf("\n");
        if (last >= 0 || partial.length > 64_000 || chunk.done) {
          const split = !chunk.done && last >= 0 ? last + 1 : partial.length;
          const prefix = new Date().toISOString() + " " + channel + " ";
          const text = partial.slice(0, split).split("\n").filter(Boolean).map(line => prefix + line + "\n").join("");
          partial = partial.slice(split);
          if (text) await this.logs.append(row.run_id, row.mode, name, text).catch(() => {});
        }
        if (chunk.done) break;
      }
    } catch (error) {
      console.error("Run log pipeline failed", row.run_id, error);
    }
  }

  handover(row: RunRow): Handover | null {
    const shuttingDown = this.shutdownHandovers.get(row.run_id);
    if (shuttingDown) return shuttingDown;
    if (row.status !== "handover") return null;
    const raw = row.account_id && row.mode !== "watcher"
      ? this.lease(row.mode, row.account_id)?.handover_json
      : this.bus.db.query<{ document: string }, [string]>("SELECT document FROM watcher_handovers WHERE run_id=?").get(row.run_id)?.document;
    return raw ? JSON.parse(raw) as Handover : null;
  }

  private writeHandover(row: RunRow, handover: Handover) {
    if (this.shutdownHandovers.has(row.run_id)) {
      this.shutdownHandovers.set(row.run_id, handover);
      return;
    }
    const json = JSON.stringify(handover);
    if (row.account_id && row.mode !== "watcher") {
      this.bus.db.query("UPDATE leases SET status='handover',handover_json=? WHERE mode=? AND account_id=? AND run_id=?")
        .run(json, row.mode, row.account_id, row.run_id);
    } else {
      this.bus.db.query("INSERT INTO watcher_handovers VALUES (?,?) ON CONFLICT(run_id) DO UPDATE SET document=excluded.document")
        .run(row.run_id, json);
    }
  }

  save(session: Session, input: Record<string, unknown>) {
    const row = this.guard(session, false);
    const handover = this.handover(row);
    const inActive = row.status === "active" && !handover;
    if (!inActive && (!handover || handover.handoverId !== input.handoverId || Date.now() > handover.deadline || handover.complete)) {
      throw new Fault(409, "STALE_EPOCH", "Checkpoint write is outside the active run or its handover");
    }
    if (inActive && input.handoverId !== undefined) throw new Fault(409, "STALE_EPOCH", "No handover is active");
    const envelope = this.bus.commit(emit => this.checkpoints.stage(
      emit, session.namespace, session.epoch, session.accountId, input.data, input.schemaVersion, handover?.handoverId,
    ));
    return this.checkpoints.remember(envelope);
  }

  completeHandover(session: Session, input: Record<string, unknown>) {
    const row = this.guard(session, false);
    const handover = this.handover(row);
    if (!handover || handover.handoverId !== input.handoverId || Date.now() > handover.deadline) {
      throw new Fault(409, "STALE_EPOCH", "Handover expired");
    }
    if (handover.complete) return { completed: true };
    if (input.decision !== undefined && handover.action === "stop") {
      const decision = record(input.decision);
      const refs = (value: unknown): OrderRef[] => {
        if (value === undefined) return [];
        if (!Array.isArray(value) || value.length > 1000) bad("Invalid stop order list");
        return value.map(item => reference(record(item)));
      };
      const result = { retain: refs(decision.retain), cancel: refs(decision.cancel) };
      const selected = [...result.retain, ...result.cancel].map(ref => {
        const matches = selection(handover.orders, ref);
        if (matches.length !== 1) bad("Stop decision must identify one owned order");
        return orderIdentity(matches[0]);
      });
      if (selected.length !== new Set(selected).size) bad("Stop decision contains duplicate order references");
      handover.decision = result;
    }
    handover.complete = true;
    if (this.shutdownHandovers.has(row.run_id)) {
      this.shutdownHandovers.set(row.run_id, handover);
      return { completed: true };
    }
    this.bus.commit(emit => {
      this.writeHandover(row, handover);
      emit("sys.handover_result", "core", { runId: row.run_id, handoverId: handover.handoverId, decision: handover.decision });
    });
    return { completed: true };
  }

  async stop(id: string, next?: Next, interrupted = false, meta?: OperationMeta) {
    const row = this.get(id);
    if (row.status === "handover") {
      if (next) throw new Fault(409, "ACCOUNT_LOCKED", "Handover is already in progress");
      return { runId: id, status: "handover" };
    }
    if (!running.includes(row.status)) return this.summary(row);
    const account = row.account_id && row.mode !== "watcher" ? this.orders.account(row.mode, row.account_id) : undefined;
    const handover: Handover = {
      handoverId: randomUUID(),
      action: next ? "replace" : "stop",
      runId: id,
      orders: account ? this.orders.owned(account, id).map(item => item.order) : [],
      deadline: Date.now() + 3000,
      next,
      interrupted,
      actor: meta?.actor ?? next?.actor,
      reason: meta?.reason ?? next?.reason,
    };
    this.bus.commit(emit => {
      this.bus.db.query("UPDATE active_runs SET status='handover' WHERE run_id=?").run(id);
      this.writeHandover(row, handover);
      emit("sys.handover", "core", { handoverId: handover.handoverId, action: handover.action, runId: id, orders: handover.orders });
    });
    return this.finish(this.get(id));
  }

  private async finish(row: RunRow) {
    const id = row.run_id;
    if (this.inflight.has(id)) return { runId: id, status: "handover" };
    this.inflight.add(id);
    try {
      const initial = this.handover(row);
      if (!initial) throw new Error("Missing persistent handover record");
      const child = this.children.get(id);
      if (child) {
        child.kill("SIGTERM");
        await Promise.race([child.exited, Bun.sleep(Math.max(0, initial.deadline - Date.now()))]);
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        await child.exited;
      }
      const handover = this.handover(row) ?? initial;
      if (!handover.next && row.mode === "watcher") {
        this.lifecycle(row, handover.interrupted ? "interrupted" : "stopped", {
          ...(handover.actor ? { actor: handover.actor } : {}),
          ...(handover.reason ? { reason: handover.reason } : {}),
        });
        this.bus.db.query("DELETE FROM watcher_handovers WHERE run_id=?").run(id);
        return this.summary(this.get(id));
      }
      if (!row.account_id || row.mode === "watcher") throw new Error("Missing account binding");
      const account = this.orders.account(row.mode, row.account_id);
      return await this.orders.serial.run(accountKey(account.mode, account.id), async () => {
        await account.refresh();
        await this.orders.settle(account, id);
        for (let attempt = 0; attempt < 3; attempt++) {
          const pending = planCancel(this.orders.owned(account, id), account.view(), handover.next, handover.decision);
          if (!pending.length) break;
          for (const order of pending) await account.cancel(order);
          await account.refresh();
        }
        if (planCancel(this.orders.owned(account, id), account.view(), handover.next, handover.decision).length) {
          throw new Fault(503, "RECONCILING", "Open orders still need reconciliation");
        }
        const next = handover.next;
        if (next) {
          await this.verifyArtifact(next.artifact.artifactPath, next.artifact.codeHash);
          const oldTargetLabel = targetName(JSON.parse(row.target_json) as Target);
          const newTargetLabel = targetName(next.spec);
          const opActor = next.actor ?? handover.actor;
          const opReason = next.reason ?? handover.reason;
          let checkpoint: CheckpointEnvelope<unknown> | undefined;
          const replacement = this.bus.commit(emit => {
            this.bus.db.query("UPDATE active_runs SET status='stopped',ended_at=? WHERE run_id=?").run(Date.now(), id);
            emit("sys.run_lifecycle", "core", this.summary(this.get(id), {
              transition: "replaced",
              ...(opActor ? { actor: opActor } : {}),
              ...(opReason ? { reason: opReason } : {}),
              ...(newTargetLabel ? { replacedByTarget: newTargetLabel } : {}),
              handoverOrders: next.policy,
            }));
            const newRun = this.insert(next.spec, next.artifact, emit, account, id);
            this.orders.reassign(account, id, newRun.run_id);
            if (next.resetState) checkpoint = this.checkpoints.stage(emit, newRun.namespace, newRun.epoch, account.id, {}, 1);
            return newRun;
          }, next.resetState ? 3 : 2);
          this.launchMeta.delete(id);
          this.resumedRuns.delete(id);
          this.launchMeta.set(replacement.run_id, {
            ...(opActor ? { actor: opActor } : {}),
            ...(opReason ? { reason: opReason } : {}),
            replacedRunId: id,
            ...(oldTargetLabel ? { replacedTarget: oldTargetLabel } : {}),
          });
          if (checkpoint) this.checkpoints.remember(checkpoint);
          return this.spawn(replacement);
        }
        const status = handover.interrupted ? "interrupted" : "stopped";
        this.lifecycle(row, status, {
          ...(handover.actor ? { actor: handover.actor } : {}),
          ...(handover.reason ? { reason: handover.reason } : {}),
        });
        const view = account.view();
        if (view.openOrders.length || Object.values(view.positions).some(position => position.long.qty > 0 || position.short.qty > 0)) {
          this.bus.publish("sys.alert", "core", {
            level: "warn",
            title: "Stopped strategy left exchange exposure",
            runId: id,
            accountId: account.id,
            mode: account.mode,
            orders: view.openOrders,
            positions: view.positions,
          });
        }
        return this.summary(this.get(id));
      });
    } catch (error) {
      this.report(id, error);
      throw error;
    } finally {
      this.inflight.delete(id);
    }
  }

  private report(runId: string, error: unknown) {
    if (this.stopping) return;
    const retry = this.retryAt.get(runId) ?? 0;
    if (Date.now() < retry) return;
    this.retryAt.set(runId, Date.now() + 10_000);
    this.bus.publish("sys.alert", "core", {
      level: "critical",
      title: "Managed run requires reconciliation",
      runId,
      body: (error as Error).message,
    });
  }

  async cleanOrphans() {
    const active = new Set(this.activeRows().map(row => row.run_id));
    const binding = "QUANT_SOCKET=" + socketPath(this.config.dataDir, "runtime");
    const children: number[] = [];
    for (const item of await readdir("/proc")) {
      if (!/^\d+$/.test(item) || Number(item) === process.pid) continue;
      const name = await readFile("/proc/" + item + "/comm", "utf8").catch(() => "");
      if (name.trim() !== basename(process.execPath)) continue;
      const env = await readFile("/proc/" + item + "/environ", "utf8").catch(() => "");
      const values = env.split("\0");
      if (!values.includes(binding) || !values.some(value => value.startsWith("QUANT_RUN_ID=") && active.has(value.slice(13)))) continue;
      try { process.kill(Number(item), "SIGKILL"); children.push(Number(item)); } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
      }
    }
    for (const pid of children) {
      for (let attempt = 0; attempt < 20; attempt++) {
        const env = await readFile("/proc/" + pid + "/environ", "utf8").catch(() => "");
        if (!env.split("\0").includes(binding)) break;
        if (attempt === 19) throw new Error("Could not confirm orphan exit for PID " + pid);
        await Bun.sleep(50);
      }
    }
    this.bus.db.query("UPDATE active_runs SET pid=NULL WHERE pid IS NOT NULL").run();
    for (const row of this.activeRows()) {
      if (row.status === "handover") continue;
      if (row.mode === "shadow" && !row.persistent) {
        void this.stop(row.run_id, undefined, true).catch(error => this.report(row.run_id, error));
      } else {
        if (row.persistent) this.resumedRuns.add(row.run_id);
        this.lifecycle(row, row.persistent ? "starting" : "interrupted");
      }
    }
  }

  recover() {
    if (this.stopping) return;
    const rows = this.activeRows().sort((a, b) => Number(b.status === "handover") - Number(a.status === "handover"));
    for (const row of rows) {
      const id = row.run_id;
      if (this.inflight.has(id) || this.children.has(id) || Date.now() < (this.retryAt.get(id) ?? 0)) continue;
      const account = row.account_id && row.mode !== "watcher" ? this.orders.accounts.get(accountKey(row.mode, row.account_id)) : undefined;
      if (row.account_id && !account?.healthy().ready) continue;
      if (row.status === "handover") void this.finish(row).catch(() => {});
      else if (row.status === "starting") {
        this.inflight.add(id);
        void this.spawn(row).catch(error => this.report(id, error)).finally(() => this.inflight.delete(id));
      }
    }
  }

  /** Creates transient handover records for all running scripts so they save final Checkpoints on core shutdown! */
  async shutdown() {
    this.stopping = true;
    const entries = [...this.children.entries()];
    const deadline = Date.now() + 3000;
    for (const [runId, child] of entries) {
      const handover: Handover = {
        handoverId: randomUUID(),
        action: "shutdown",
        runId,
        orders: [],
        deadline,
      };
      this.shutdownHandovers.set(runId, handover);
      this.bus.publish("sys.handover", "core", {
        handoverId: handover.handoverId,
        action: handover.action,
        runId,
        orders: [],
      });
      child.kill("SIGTERM");
    }
    const children = entries.map(([, child]) => child);
    await Promise.race([Promise.all(children.map(child => child.exited)), Bun.sleep(3100)]);
    for (const child of children) if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await Promise.all(children.map(child => child.exited));
    this.shutdownHandovers.clear();
    await this.logs.drain();
  }
}
