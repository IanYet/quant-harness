import type { Database } from "bun:sqlite";
import { lstat, mkdir, readFile, readdir, realpath, unlink } from "node:fs/promises";
import { join, relative } from "node:path";
import type { RunKind } from "../shared/config";
import { atomicFile } from "../shared/fs";
import { bad, Fault, ID, missing, oneOf, record, str, stringList } from "../shared/http";
import {
  artifactPathFor, compileManagedSource, projectRoot, readManagedSource, scriptNamePattern,
  strategyIdPattern, verifyImmutableFile, type Artifact, type SealedMeta,
} from "../shared/script-builder";

const dimensions = ["regime", "style", "account_fit", "factor"] as const;
const lifecycles = ["sealed", "backtested", "shadow", "live", "shelved", "deprecated"] as const;

interface Strategy {
  strategy_id: string;
  family: string;
  version: string;
  file_path: string;
  source_hash: string;
  code_hash: string;
  sdk_hash: string;
  parent_id: string | null;
  lifecycle: string;
  diff_summary: string;
  created_at: number;
  updated_at: number;
}

type Tags = Partial<Record<typeof dimensions[number], string[]>>;

function tags(value: unknown): Tags {
  const obj = record(value ?? {});
  return Object.fromEntries(Object.entries(obj).map(([key, items]) => [
    oneOf(key === "factors" ? "factor" : key, "tag dimension", dimensions), stringList(items, key),
  ]));
}

export class StrategyRegistry {
  constructor(private readonly dir: string, private readonly db: Database, private readonly sdkDir = join(projectRoot, "packages/tools")) {}

  async validate(path: unknown, kind: RunKind) {
    const snapshot = await readManagedSource(this.dir, path, kind);
    const { diagnostics } = await compileManagedSource(this.dir, snapshot.source, kind, { build: false, sdkDir: this.sdkDir });
    return { valid: !diagnostics.some(diag => diag.level === "error"), diagnostics };
  }

  private async build(source: Uint8Array, kind: RunKind) {
    const { diagnostics, artifact } = await compileManagedSource(this.dir, source, kind, { build: true, sdkDir: this.sdkDir });
    if (!artifact) throw new Fault(422, "VALIDATION_FAILED", "Static checks failed", { diagnostics });
    return artifact;
  }

  get(id: unknown) {
    const strategyId = str(id, "strategyId", strategyIdPattern);
    return this.db.query<Strategy, [string]>("SELECT * FROM strategies WHERE strategy_id=?").get(strategyId) ?? missing("Unknown strategy " + strategyId);
  }

  async resolveSource(args: { strategyId?: unknown; draftPath?: unknown }): Promise<{ source: Uint8Array; target: string; codeHash: string }> {
    if (args.strategyId !== undefined) {
      const s = this.get(args.strategyId);
      const sourcePath = join(this.dir, s.file_path);
      await verifyImmutableFile(sourcePath, s.source_hash);
      return { source: await readFile(sourcePath), target: s.strategy_id, codeHash: s.code_hash };
    }
    const snapshot = await readManagedSource(this.dir, args.draftPath, "strategy");
    const artifact = await this.build(snapshot.source, "strategy");
    return { source: snapshot.source, target: relative(this.dir, snapshot.absolute), codeHash: artifact.codeHash };
  }

  async prepare(args: { kind: RunKind; strategyId?: unknown; path?: unknown }): Promise<Artifact> {
    if (args.strategyId !== undefined) {
      if (args.kind !== "strategy") bad("Only strategy runs accept strategyId");
      const s = this.get(args.strategyId);
      const artifactPath = artifactPathFor(this.dir, s.code_hash);
      await Promise.all([
        verifyImmutableFile(join(this.dir, s.file_path), s.source_hash),
        verifyImmutableFile(artifactPath, s.code_hash),
      ]);
      return { strategyId: s.strategy_id, artifactPath, sourceHash: s.source_hash, codeHash: s.code_hash, sdkHash: s.sdk_hash };
    }
    const snapshot = await readManagedSource(this.dir, args.path, args.kind);
    return this.build(snapshot.source, args.kind);
  }

  async seal(input: Record<string, unknown>) {
    const family = str(input.family, "family", ID);
    const summary = str(input.summary, "summary");
    const snapshot = await readManagedSource(this.dir, input.draftPath, "strategy");
    const draft = this.db.query<{ parent_id: string; inherited_tags_json: string }, [string]>(
      "SELECT parent_id,inherited_tags_json FROM strategy_drafts WHERE draft_path=?",
    ).get(relative(this.dir, snapshot.absolute));
    const tagValues = { ...tags(draft ? JSON.parse(draft.inherited_tags_json) : undefined), ...tags(input.tags) };
    const parent = input.parentId !== undefined ? this.get(input.parentId).strategy_id : draft?.parent_id ?? null;
    // Backtest is completely optional — default lifecycle is "sealed" (or "backtested" if specified).
    const lifecycle = oneOf(input.lifecycle ?? "sealed", "lifecycle", lifecycles);
    const artifact = await this.build(snapshot.source, "strategy");
    return this.publishSeal(snapshot.source, artifact, { family, summary, lifecycle, parent, tagValues });
  }

  private async publishSeal(source: Uint8Array, artifact: Artifact, options: {
    family: string; summary: string; lifecycle: string; parent: string | null; tagValues: Tags;
  }) {
    const { family, summary, lifecycle, parent, tagValues } = options;
    const folder = join(this.dir, "strategies", family);
    await mkdir(folder, { recursive: true, mode: 0o750 });
    if (await realpath(folder) !== folder) bad("Family directory must not be a symlink");
    const files = await readdir(folder);
    const reserved = this.db.transaction(() => {
      const published = this.db.query<{ version: string }, [string]>("SELECT version FROM strategies WHERE family=?").all(family);
      const pending = this.db.query<{ strategy_id: string }, [string]>("SELECT strategy_id FROM pending_seals WHERE strategy_id GLOB ?").all(family + "@*");
      const versions = [
        ...files.filter(name => /^v\d+\.ts$/.test(name)).map(name => name.slice(0, -3)),
        ...published.map(row => row.version),
        ...pending.map(row => row.strategy_id.split("@")[1]),
      ];
      const version = "v" + (Math.max(0, ...versions.map(value => Number(value.slice(1)))) + 1);
      const now = Date.now();
      const s: Strategy = {
        strategy_id: family + "@" + version,
        family,
        version,
        file_path: join("strategies", family, version + ".ts"),
        source_hash: artifact.sourceHash,
        sdk_hash: artifact.sdkHash,
        code_hash: artifact.codeHash,
        parent_id: parent,
        lifecycle,
        diff_summary: summary,
        created_at: now,
        updated_at: now,
      };
      this.db.query("INSERT INTO pending_seals VALUES (?,?)").run(s.strategy_id, JSON.stringify({ s, tags: tagValues }));
      return s;
    }).immediate();

    const meta: SealedMeta = {
      strategyId: reserved.strategy_id,
      family: reserved.family,
      version: reserved.version,
      filePath: reserved.file_path,
      sourceHash: reserved.source_hash,
      sdkHash: reserved.sdk_hash,
      codeHash: reserved.code_hash,
    };
    await atomicFile(join(this.dir, reserved.file_path), source, 0o444, true);
    await atomicFile(join(this.dir, "strategies", family, reserved.version + ".meta.json"), JSON.stringify(meta, null, 2), 0o444, true);
    this.commitSeal(reserved, tagValues);
    return { ...artifact, strategyId: reserved.strategy_id, path: reserved.file_path };
  }

  private commitSeal(s: Strategy, values: Tags) {
    this.db.transaction(() => {
      this.db.query("INSERT INTO strategies VALUES (?,?,?,?,?,?,?,?,?,?,?,?)").run(
        s.strategy_id, s.family, s.version, s.file_path, s.source_hash, s.sdk_hash, s.code_hash, s.parent_id,
        s.lifecycle, s.diff_summary, s.created_at, s.updated_at,
      );
      this.writeTags(s.strategy_id, values);
      this.db.query("DELETE FROM pending_seals WHERE strategy_id=?").run(s.strategy_id);
    }).immediate();
  }

  async recover() {
    for (const row of this.db.query<{ strategy_id: string; metadata_json: string }, []>("SELECT * FROM pending_seals").all()) {
      const { s, tags: values } = JSON.parse(row.metadata_json) as { s: Strategy; tags: Tags };
      const path = join(this.dir, s.file_path);
      try {
        await lstat(path);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        this.db.query("DELETE FROM pending_seals WHERE strategy_id=?").run(s.strategy_id);
        continue;
      }
      await verifyImmutableFile(path, s.source_hash);
      await verifyImmutableFile(artifactPathFor(this.dir, s.code_hash), s.code_hash);
      const metaPath = join(this.dir, "strategies", s.family, s.version + ".meta.json");
      if (!await lstat(metaPath).catch(() => undefined)) {
        const meta: SealedMeta = {
          strategyId: s.strategy_id, family: s.family, version: s.version, filePath: s.file_path,
          sourceHash: s.source_hash, sdkHash: s.sdk_hash, codeHash: s.code_hash,
        };
        await atomicFile(metaPath, JSON.stringify(meta, null, 2), 0o444, true);
      }
      this.commitSeal(s, values);
    }
  }

  private readTags(id: string) {
    const rows = this.db.query<{ dimension: keyof Tags; value: string }, [string]>(
      "SELECT dimension,value FROM strategy_tags WHERE strategy_id=? ORDER BY dimension,value",
    ).all(id);
    const result: Tags = {};
    for (const { dimension, value } of rows) (result[dimension] ??= []).push(value);
    return result;
  }

  private writeTags(id: string, values: Tags) {
    for (const [key, items] of Object.entries(values)) {
      this.db.query("DELETE FROM strategy_tags WHERE strategy_id=? AND dimension=?").run(id, key);
      for (const value of items) this.db.query("INSERT INTO strategy_tags VALUES (?,?,?)").run(id, key, value);
    }
  }

  search(filters: URLSearchParams) {
    const clauses: string[] = [];
    const params: string[] = [];
    for (const key of ["family", "lifecycle"]) {
      const val = filters.get(key);
      if (val) { clauses.push("s." + key + "=?"); params.push(val); }
    }
    for (const key of dimensions) {
      for (const val of filters.getAll(key)) {
        clauses.push("EXISTS(SELECT 1 FROM strategy_tags t WHERE t.strategy_id=s.strategy_id AND t.dimension=? AND t.value=?)");
        params.push(key, val);
      }
    }
    const rows = this.db.query<Strategy, string[]>(
      "SELECT s.* FROM strategies s WHERE " + (clauses.join(" AND ") || "1") + " ORDER BY s.updated_at DESC LIMIT 500",
    ).all(...params);
    return rows.map(s => ({
      ...s,
      tags: this.readTags(s.strategy_id),
      lastBacktest: this.db.query("SELECT * FROM backtest_runs WHERE target=? ORDER BY created_at DESC LIMIT 1").get(s.strategy_id),
    }));
  }

  async describe(id: unknown) {
    const s = this.get(id);
    await verifyImmutableFile(join(this.dir, s.file_path), s.source_hash);
    const lineage: Strategy[] = [];
    for (let p = s.parent_id; p;) {
      const parent = this.get(p);
      lineage.push(parent);
      p = parent.parent_id;
    }
    return {
      ...s,
      source: await readFile(join(this.dir, s.file_path), "utf8"),
      lineage,
      tags: this.readTags(s.strategy_id),
      notes: this.db.query("SELECT * FROM strategy_notes WHERE strategy_id=? ORDER BY created_at").all(s.strategy_id),
      backtests: this.db.query("SELECT * FROM backtest_runs WHERE target=? ORDER BY created_at DESC LIMIT 100").all(s.strategy_id),
    };
  }

  async fork(input: Record<string, unknown>) {
    const parent = this.get(input.fromStrategyId);
    const name = str(input.draftName, "draftName");
    const filename = str(name.endsWith(".ts") ? name : name + ".ts", "draftName", scriptNamePattern);
    const path = join("strategies", "_drafts", filename);
    const reason = str(input.reason, "reason");
    await verifyImmutableFile(join(this.dir, parent.file_path), parent.source_hash);
    try {
      await atomicFile(join(this.dir, path), await readFile(join(this.dir, parent.file_path)), 0o640, true);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "EEXIST") throw new Fault(409, "DRAFT_EXISTS", "Draft already exists");
      throw error;
    }
    try {
      this.db.query("INSERT INTO strategy_drafts VALUES (?,?,?,?,?)")
        .run(path, parent.strategy_id, JSON.stringify(this.readTags(parent.strategy_id)), reason, Date.now());
    } catch (error) {
      await unlink(join(this.dir, path));
      throw error;
    }
    return { draftPath: path, parentId: parent.strategy_id };
  }

  tag(id: unknown, input: Record<string, unknown>) {
    const { strategy_id: key, lifecycle: old } = this.get(id);
    const lifecycle = oneOf(input.lifecycle ?? old, "lifecycle", lifecycles);
    const note = input.note === undefined ? undefined : str(input.note, "note");
    const author = oneOf(input.author ?? "user", "author", ["user", "human", "cron_review", "script_triggered", "auto"]);
    const values = tags(input.tags);
    this.db.transaction(() => {
      const ts = Date.now();
      this.writeTags(key, values);
      if (note) this.db.query("INSERT INTO strategy_notes(strategy_id,author,note,created_at) VALUES (?,?,?,?)").run(key, author, note, ts);
      this.db.query("UPDATE strategies SET lifecycle=?,updated_at=? WHERE strategy_id=?").run(lifecycle, ts, key);
    }).immediate();
    return { strategyId: key, lifecycle, tags: this.readTags(key) };
  }
}
