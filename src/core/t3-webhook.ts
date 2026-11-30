import { createHmac, randomUUID } from "node:crypto";
import type { Database } from "bun:sqlite";
import type { NormalizedT3ModelSelection } from "@quant/tools";
import { readSecret, type HarnessConfig } from "../shared/config";
import { bad, Fault, ID, integer, record, str } from "../shared/http";
import { mergeT3ModelSelection } from "../shared/t3-model";

export interface T3Secrets {
  webhookUrl: string;
  signingSecret: string;
  signatureHeader: string;
  signaturePrefix: string;
}

export interface T3DispatchRequest {
  prompt: string;
  dedupKey: string;
  title?: string;
  cooldownSec?: number;
  context?: Record<string, unknown>;
  profile?: string;
  modelSelection?: NormalizedT3ModelSelection;
  sourceScope: string;
  runId?: string;
}

export interface T3DispatchRecord {
  task_id: string;
  run_id: string | null;
  source_scope: string;
  dedup_key: string;
  prompt: string;
  title: string | null;
  profile: string | null;
  model_selection_json: string | null;
  status: string;
  created_at: number;
  dispatched_at: number | null;
  error: string | null;
}

export function loadT3Secrets(cfg: Pick<HarnessConfig, "secretsDir" | "t3">): T3Secrets | undefined {
  if (!cfg.t3.enabled) return undefined;
  const raw = readSecret(cfg.secretsDir, cfg.t3.credentialFile ?? "secrets.t3.json");
  if (!Object.keys(raw).length) return undefined;
  const url = new URL(str(raw.webhookUrl, "t3.webhookUrl"));
  if (url.protocol !== "https:" && url.protocol !== "http:") bad("Invalid t3.webhookUrl protocol");
  return {
    webhookUrl: url.href,
    signingSecret: str(raw.signingSecret, "t3.signingSecret"),
    signatureHeader: str(raw.signatureHeader ?? "x-quant-signature", "t3.signatureHeader"),
    signaturePrefix: typeof raw.signaturePrefix === "string" ? raw.signaturePrefix : "sha256=",
  };
}

export function signWebhookBody(rawBody: string, secret: string, prefix = "sha256="): string {
  return prefix + createHmac("sha256", secret).update(rawBody).digest("hex");
}

export class T3WebhookDispatcher {
  private secrets?: T3Secrets;
  private readonly fetchImpl: typeof fetch;
  private inflight = new Set<Promise<void>>();

  constructor(
    private readonly db: Database,
    private cfg: Pick<HarnessConfig, "secretsDir" | "t3">,
    opts: { secrets?: T3Secrets; fetchImpl?: typeof fetch } = {},
  ) {
    this.ensureSchema();
    this.secrets = opts.secrets ?? loadT3Secrets(cfg);
    this.fetchImpl = opts.fetchImpl ?? fetch;
  }

  private ensureSchema() {
    const cols = new Set(
      this.db.query<{ name: string }, []>("PRAGMA table_info(t3_dispatches)").all().map(c => c.name),
    );
    if (!cols.size) return;
    if (!cols.has("profile")) {
      this.db.exec("ALTER TABLE t3_dispatches ADD COLUMN profile TEXT");
    }
    if (!cols.has("model_selection_json")) {
      this.db.exec("ALTER TABLE t3_dispatches ADD COLUMN model_selection_json TEXT");
    }
  }

  reload(cfg: Pick<HarnessConfig, "secretsDir" | "t3">) {
    this.cfg = cfg;
    this.secrets = loadT3Secrets(cfg);
  }

  parseInput(raw: Record<string, unknown>, sourceScope: string, runId?: string): T3DispatchRequest {
    const prompt = str(raw.prompt, "prompt", /^[\s\S]{1,20000}$/);
    const dedupKey = str(raw.dedupKey ?? raw.title ?? "manual", "dedupKey", /^[\s\S]{1,160}$/);
    const title = raw.title === undefined ? undefined : str(raw.title, "title", /^[\s\S]{1,160}$/);
    const cooldownSec = raw.cooldownSec === undefined ? undefined : integer(raw.cooldownSec, "cooldownSec", 0, 86_400);
    const context = raw.context === undefined ? undefined : record(raw.context);
    if (context && Buffer.byteLength(JSON.stringify(context)) > 32_000) bad("Agent context exceeds 32 KB");

    const profiles = this.cfg.t3.profiles ?? {};
    const requestedProfile = raw.profile === undefined || raw.profile === ""
      ? undefined
      : str(raw.profile, "profile", ID);
    if (requestedProfile !== undefined && !Object.hasOwn(profiles, requestedProfile)) {
      bad("Unknown T3 profile: " + requestedProfile);
    }

    const effort = raw.effort === undefined ? undefined : str(raw.effort, "effort", /^[\S ]{1,128}$/);
    const hasExplicitFullModel = raw.modelSelection !== undefined &&
      typeof raw.modelSelection === "object" &&
      raw.modelSelection !== null &&
      !Array.isArray(raw.modelSelection) &&
      (raw.modelSelection as Record<string, unknown>).model !== undefined;

    let resolvedProfile: string | undefined;
    let base: NormalizedT3ModelSelection | undefined;
    if (requestedProfile !== undefined) {
      resolvedProfile = requestedProfile;
      base = profiles[requestedProfile];
    } else if (!hasExplicitFullModel && this.cfg.t3.defaultProfile && Object.hasOwn(profiles, this.cfg.t3.defaultProfile)) {
      resolvedProfile = this.cfg.t3.defaultProfile;
      base = profiles[this.cfg.t3.defaultProfile];
    }

    const modelSelection = mergeT3ModelSelection(base, raw.modelSelection, effort);
    if (hasExplicitFullModel) {
      resolvedProfile = undefined;
    }

    return { prompt, dedupKey, title, cooldownSec, context, profile: resolvedProfile, modelSelection, sourceScope, runId };
  }

  trigger(
    input: T3DispatchRequest,
    now = Date.now(),
  ): { taskId: string; status: string; deduplicated?: boolean; profile?: string; modelSelection?: NormalizedT3ModelSelection } {
    if (!this.secrets) {
      throw new Fault(503, "T3_WEBHOOK_UNCONFIGURED", "T3 Code webhook is not configured or enabled");
    }
    const cooldownKey = `${input.sourceScope}:${input.dedupKey}`;
    const cooldownMs = (input.cooldownSec ?? this.cfg.t3.dedupCooldownSec) * 1000;

    const admitted = this.db.transaction(() => {
      const activeCooldown = this.db.query<{ expires: number; task_id: string }, [string]>(
        "SELECT expires, task_id FROM t3_cooldown WHERE key=?",
      ).get(cooldownKey);
      if (activeCooldown && now < activeCooldown.expires) {
        const existing = this.get(activeCooldown.task_id);
        return {
          taskId: activeCooldown.task_id,
          status: "deduplicated",
          deduplicated: true,
          profile: existing?.profile,
          modelSelection: existing?.modelSelection,
        };
      }

      const dayStart = Math.floor(now / 86_400_000) * 86_400_000;
      const dailyCount = this.db.query<{ n: number }, [number]>(
        "SELECT COUNT(*) AS n FROM t3_dispatches WHERE created_at>=?",
      ).get(dayStart)!.n;
      if (dailyCount >= this.cfg.t3.dailyMaxTasks) {
        throw new Fault(429, "RATE_LIMITED", "Daily T3 webhook task limit reached (" + this.cfg.t3.dailyMaxTasks + ")");
      }

      if (input.runId) {
        const hourAgo = now - 3_600_000;
        const runCount = this.db.query<{ n: number }, [string, number]>(
          "SELECT COUNT(*) AS n FROM t3_dispatches WHERE run_id=? AND created_at>=?",
        ).get(input.runId, hourAgo)!.n;
        if (runCount >= this.cfg.t3.maxPerRunPerHour) {
          throw new Fault(429, "RATE_LIMITED", "Per-run hourly T3 webhook limit reached (" + this.cfg.t3.maxPerRunPerHour + ")");
        }
      }

      const taskId = randomUUID();
      this.db.query(
        "INSERT INTO t3_dispatches(task_id,run_id,source_scope,dedup_key,prompt,title,profile,model_selection_json,status,created_at) " +
        "VALUES (?,?,?,?,?,?,?,?,'queued',?)",
      ).run(
        taskId,
        input.runId ?? null,
        input.sourceScope,
        input.dedupKey,
        input.prompt,
        input.title ?? null,
        input.profile ?? null,
        input.modelSelection ? JSON.stringify(input.modelSelection) : null,
        now,
      );
      if (cooldownMs > 0) {
        this.db.query(
          "INSERT INTO t3_cooldown(key,expires,task_id) VALUES (?,?,?) " +
          "ON CONFLICT(key) DO UPDATE SET expires=excluded.expires,task_id=excluded.task_id",
        ).run(cooldownKey, now + cooldownMs, taskId);
      }
      return {
        taskId,
        status: "queued",
        deduplicated: false,
        profile: input.profile,
        modelSelection: input.modelSelection,
      };
    }).immediate();

    if (!admitted.deduplicated) {
      const secret = this.secrets;
      const job = this.deliver(admitted.taskId, input, secret, now).finally(() => { this.inflight.delete(job); });
      this.inflight.add(job);
    }
    return admitted;
  }

  private async deliver(taskId: string, input: T3DispatchRequest, secret: T3Secrets, ts: number) {
    const payload = {
      taskId,
      actor: "auto",
      readonly: true,
      title: input.title ?? input.dedupKey,
      dedupKey: input.dedupKey,
      sourceScope: input.sourceScope,
      runId: input.runId ?? null,
      profile: input.profile ?? null,
      modelSelection: input.modelSelection ?? null,
      prompt: input.prompt,
      context: input.context ?? {},
      ts,
    };
    const rawBody = JSON.stringify(payload);
    const signature = signWebhookBody(rawBody, secret.signingSecret, secret.signaturePrefix);
    try {
      const res = await this.fetchImpl(secret.webhookUrl, {
        method: "POST",
        redirect: "error",
        signal: AbortSignal.timeout(15_000),
        headers: {
          "content-type": "application/json",
          [secret.signatureHeader]: signature,
          "x-quant-delivery-id": taskId,
          "x-quant-actor": "auto",
          "x-quant-readonly": "1",
        },
        body: rawBody,
      });
      if (!res.ok) {
        const detail = await res.text().catch(() => "");
        throw new Error(`T3 webhook HTTP ${res.status}${detail ? ": " + detail.slice(0, 200) : ""}`);
      }
      this.db.query("UPDATE t3_dispatches SET status='dispatched',dispatched_at=?,error=NULL WHERE task_id=?")
        .run(Date.now(), taskId);
    } catch (error) {
      const msg = (error as Error).message;
      console.warn("T3 webhook delivery failed", taskId, msg);
      this.db.query("UPDATE t3_dispatches SET status='failed',error=? WHERE task_id=?").run(msg, taskId);
    }
  }

  async drain() {
    await Promise.allSettled(this.inflight.values());
  }

  get(taskId: string, expectedRunId?: string) {
    const row = this.db.query<T3DispatchRecord, [string]>("SELECT * FROM t3_dispatches WHERE task_id=?").get(taskId);
    if (!row) return null;
    if (expectedRunId !== undefined && row.run_id !== expectedRunId) return null;
    let modelSelection: NormalizedT3ModelSelection | undefined;
    if (row.model_selection_json) {
      try { modelSelection = JSON.parse(row.model_selection_json) as NormalizedT3ModelSelection; } catch {}
    }
    return {
      taskId: row.task_id,
      status: row.status,
      title: row.title ?? undefined,
      sourceScope: row.source_scope,
      profile: row.profile ?? undefined,
      modelSelection,
      createdAt: row.created_at,
      dispatchedAt: row.dispatched_at ?? undefined,
      error: row.error ?? undefined,
    };
  }

  health() {
    const dayStart = Math.floor(Date.now() / 86_400_000) * 86_400_000;
    const todayCount = this.db.query<{ n: number }, [number]>("SELECT COUNT(*) AS n FROM t3_dispatches WHERE created_at>=?").get(dayStart)!.n;
    const failedCount = this.db.query<{ n: number }, [number]>(
      "SELECT COUNT(*) AS n FROM t3_dispatches WHERE created_at>=? AND status='failed'",
    ).get(dayStart)!.n;
    return {
      enabled: this.cfg.t3.enabled,
      configured: Boolean(this.secrets),
      defaultProfile: this.cfg.t3.defaultProfile,
      profiles: Object.keys(this.cfg.t3.profiles ?? {}),
      todayDispatches: todayCount,
      dailyLimit: this.cfg.t3.dailyMaxTasks,
      todayFailures: failedCount,
    };
  }
}
