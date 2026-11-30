import { appendFile, mkdir, readFile, readdir, stat, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import { atomicFile } from "./fs";
import { ID, missing, oneOf, str } from "./http";

export class LogStore {
  private readonly active = new Map<string, Promise<unknown>>();
  constructor(private readonly dir: string, private readonly maxBytes = 1024 * 1024) {}

  relativePath(mode: string, name: string, runId: string) {
    const safeMode = oneOf(mode, "mode", ["watcher", "live", "shadow", "backtest"]);
    const safeName = str(name, "name", ID);
    const safeRunId = str(runId, "runId", ID);
    return join(safeMode, safeName, safeRunId + ".log");
  }

  append(runId: string, mode: string, name: string, text: string) {
    const relative = this.relativePath(mode, name, runId);
    const path = join(this.dir, relative);
    const folder = dirname(path);
    const pending = (this.active.get(runId) ?? Promise.resolve()).catch(() => {}).then(async () => {
      await mkdir(folder, { recursive: true, mode: 0o750 });
      const prior = await stat(path).catch(() => undefined);
      const differentDay = prior && new Date(prior.mtime).toISOString().slice(0, 10) !== new Date().toISOString().slice(0, 10);
      if (prior?.size && (differentDay || prior.size + Buffer.byteLength(text) > this.maxBytes)) {
        const rotated = path + "." + Date.now() + ".gz";
        await atomicFile(rotated, Bun.gzipSync(await readFile(path)), 0o640, true);
        await unlink(path);
        const archives = (await readdir(folder)).filter(file => file.startsWith(runId + ".log.") && file.endsWith(".gz")).sort();
        await Promise.all(archives.slice(0, -5).map(file => unlink(join(folder, file))));
      }
      await appendFile(path, text, { mode: 0o640 });
    });
    this.active.set(runId, pending);
    return pending.finally(() => { if (this.active.get(runId) === pending) this.active.delete(runId); });
  }

  drain() {
    return Promise.allSettled(this.active.values());
  }

  async find(runId: string, knownRelative?: string): Promise<string | null> {
    if (knownRelative) {
      const p = join(this.dir, knownRelative);
      if (await stat(p).catch(() => undefined)) return p;
    }
    const modes = await readdir(this.dir).catch(() => [] as string[]);
    for (const mode of modes) {
      const names = await readdir(join(this.dir, mode)).catch(() => [] as string[]);
      for (const name of names) {
        const candidate = join(this.dir, mode, name, runId + ".log");
        if (await stat(candidate).catch(() => undefined)) return candidate;
      }
    }
    return null;
  }

  async tail(runId: string, limit: number, since: number, match?: string, knownRelative?: string) {
    const safeRunId = str(runId, "runId", ID);
    await this.active.get(safeRunId);
    const path = await this.find(safeRunId, knownRelative);
    if (!path) missing("No logs for " + safeRunId);
    const folder = dirname(path);
    const archives = (await readdir(folder).catch(() => [] as string[]))
      .filter(file => file.startsWith(safeRunId + ".log.") && file.endsWith(".gz"))
      .sort();
    const files = [...archives.map(file => join(folder, file)), path];
    let lines: string[] = [];
    for (const file of files.reverse()) {
      const bytes = await readFile(file).catch(() => undefined);
      if (!bytes) continue;
      const text = new TextDecoder().decode(file.endsWith(".gz") ? Bun.gunzipSync(bytes) : bytes);
      const selected = text.split("\n").filter(line =>
        line && (!match || line.includes(match)) && (!since || Date.parse(line.slice(0, 24)) >= since));
      lines = [...selected, ...lines].slice(-limit);
      if (lines.length >= limit) break;
    }
    return { runId: safeRunId, lines };
  }
}
