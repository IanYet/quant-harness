import { lstat, mkdir, mkdtemp, readFile, readdir, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { RunKind } from "./config";
import { atomicFile, sha256 } from "./fs";
import { bad, Fault, missing, str } from "./http";
import type { Diagnostic } from "./script-validator";

export const projectRoot = resolve(import.meta.dir, "../..");
const validatorEntry = fileURLToPath(new URL("./script-validator.ts", import.meta.url));
const VALIDATE_TIMEOUT_MS = 60_000;
export const strategyIdPattern = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}@v[1-9][0-9]*$/;
export const scriptNamePattern = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\.ts$/;

/** Runs synchronous TypeScript type-checking + AST inspection in an isolated child process so quant-core/quant-storage never stall their event loop. */
async function validateInSubprocess(entry: string, sdk: string, project: string, kind: RunKind): Promise<Diagnostic[]> {
  const payload = new TextEncoder().encode(JSON.stringify({ entry, sdk, project, kind }));
  const proc = Bun.spawn([process.execPath, "--no-env-file", validatorEntry], {
    cwd: project,
    stdin: payload,
    stdout: "pipe",
    stderr: "pipe",
  });
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    try { proc.kill("SIGKILL"); } catch {}
  }, VALIDATE_TIMEOUT_MS);
  timer.unref?.();
  try {
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ]);
    if (timedOut) {
      throw new Error(`Script validation timed out after ${VALIDATE_TIMEOUT_MS}ms`);
    }
    if (exitCode !== 0) {
      throw new Error(`Script validation failed (exit ${exitCode}): ${stderr.trim() || stdout.trim()}`);
    }
    return JSON.parse(stdout) as Diagnostic[];
  } finally {
    clearTimeout(timer);
  }
}

export interface Artifact {
  artifactPath: string;
  sourceHash: string;
  codeHash: string;
  sdkHash: string;
  strategyId?: string;
  sourceCode?: string;
  planName?: string;
}

export interface SealedMeta {
  strategyId: string;
  family: string;
  version: string;
  filePath: string;
  sourceHash: string;
  sdkHash: string;
  codeHash: string;
}

export function artifactPathFor(dir: string, hash: string) {
  return join(dir, "artifacts", str(hash, "code hash", /^[a-f0-9]{64}$/), "entry.mjs");
}

export async function verifyImmutableFile(path: string, expectedHash: string) {
  const info = await lstat(path).catch(() => undefined);
  if (!info?.isFile() || (info.mode & 0o777) !== 0o444 || await realpath(path) !== path || sha256(await readFile(path)) !== expectedHash) {
    throw new Fault(422, "HASH_MISMATCH", "Immutable source or artifact is missing, writable or changed");
  }
}

export async function readManagedSource(dir: string, path: unknown, kind: RunKind) {
  const text = str(path, "entry path");
  const name = str(basename(text), "entry filename", scriptNamePattern);
  const allowedBases = kind === "watcher"
    ? [join(dir, "scripts/watchers")]
    : kind === "plan"
      ? [join(dir, "plans"), join(dir, "strategies/_drafts")]
      : [join(dir, "strategies/_drafts")];
  const defaultBase = allowedBases[0];
  const absolute = isAbsolute(text) ? resolve(text) : text === name ? join(defaultBase, name) : resolve(dir, text);
  if (!allowedBases.includes(dirname(absolute))) {
    bad("Entry must be under " + allowedBases.map(base => relative(dir, base)).join(" or "));
  }
  const info = await lstat(absolute).catch(() => missing("Script not found: " + text));
  if (!info.isFile() || info.size > 1024 * 1024 || (await realpath(absolute)) !== absolute) {
    bad("Entry must be a regular .ts file up to 1 MiB");
  }
  return { absolute, name, source: await readFile(absolute) };
}

export async function compileManagedSource(
  dir: string,
  source: Uint8Array,
  kind: RunKind,
  opts: { build?: boolean; sdkDir?: string } = {},
): Promise<{ diagnostics: Diagnostic[]; artifact?: Artifact }> {
  const { build = true, sdkDir = join(projectRoot, "packages/tools") } = opts;
  const temp = await mkdtemp(join(tmpdir(), "quant-build-"));
  try {
    const sdk = join(temp, "sdk");
    await mkdir(sdk);
    const filenames = (await readdir(sdkDir)).filter(name => /^[A-Za-z0-9_.-]+\.ts$/.test(name)).sort();
    const files = await Promise.all(filenames.map(async name => ({ name, bytes: await readFile(join(sdkDir, name)) })));
    const sdkHash = sha256(JSON.stringify(files.map(file => [file.name, sha256(file.bytes)])));
    await Promise.all(files.map(file => writeFile(join(sdk, file.name), file.bytes)));
    const entry = join(temp, "script.ts");
    await writeFile(entry, source);
    const sdkEntry = join(sdk, "index.ts");
    const diagnostics = await validateInSubprocess(entry, sdkEntry, projectRoot, kind);
    if (!build || diagnostics.some(item => item.level === "error")) return { diagnostics };
    const result = await Bun.build({
      entrypoints: [entry],
      root: temp,
      format: "esm",
      target: "bun",
      sourcemap: "none",
      plugins: [{
        name: "pinned-quant-sdk",
        setup(builder) {
          builder.onResolve({ filter: /^@quant\/tools$/ }, () => ({ path: sdkEntry }));
        },
      }],
    });
    if (!result.success || result.outputs.length !== 1) throw new Error("Expected one bundled script artifact");
    const sourceHash = sha256(source);
    const content = Buffer.concat([
      Buffer.from("// quant-sdk " + sdkHash + " source " + sourceHash + " bun " + Bun.version + "\n"),
      Buffer.from(await result.outputs[0].arrayBuffer()),
    ]);
    const codeHash = sha256(content);
    const artifactPath = artifactPathFor(dir, codeHash);
    try {
      await atomicFile(artifactPath, content, 0o444, true);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      await verifyImmutableFile(artifactPath, codeHash);
    }
    return {
      diagnostics,
      artifact: {
        artifactPath,
        sourceHash,
        codeHash,
        sdkHash,
        sourceCode: Buffer.from(source).toString("utf8"),
      },
    };
  } finally {
    await rm(temp, { force: true, recursive: true });
  }
}

export async function buildManagedScript(dir: string, path: unknown, kind: RunKind, sdkDir?: string): Promise<Artifact> {
  const snapshot = await readManagedSource(dir, path, kind);
  const { diagnostics, artifact } = await compileManagedSource(dir, snapshot.source, kind, { build: true, sdkDir });
  if (!artifact) throw new Fault(422, "VALIDATION_FAILED", "Static checks failed", { diagnostics });
  return { ...artifact, planName: kind === "plan" ? snapshot.name : undefined };
}

export async function validateManagedScript(dir: string, path: unknown, kind: RunKind, sdkDir?: string) {
  const snapshot = await readManagedSource(dir, path, kind);
  const { diagnostics } = await compileManagedSource(dir, snapshot.source, kind, { build: false, sdkDir });
  return { valid: !diagnostics.some(diag => diag.level === "error"), diagnostics };
}

export async function loadSealedStrategy(dir: string, rawId: unknown): Promise<Artifact> {
  const strategyId = str(rawId, "strategyId", strategyIdPattern);
  const [family, version] = strategyId.split("@");
  const metaPath = join(dir, "strategies", family, version + ".meta.json");
  const info = await lstat(metaPath).catch(() => missing("Unknown sealed strategy " + strategyId));
  if (!info.isFile() || (info.mode & 0o777) !== 0o444 || (await realpath(metaPath)) !== metaPath) {
    throw new Fault(422, "HASH_MISMATCH", "Sealed strategy metadata is missing, writable or tampered");
  }
  const meta = JSON.parse(await readFile(metaPath, "utf8")) as SealedMeta;
  if (meta.strategyId !== strategyId) throw new Fault(422, "HASH_MISMATCH", "Sealed strategy metadata ID mismatch");
  const sourcePath = join(dir, meta.filePath);
  const artifactPath = artifactPathFor(dir, meta.codeHash);
  await Promise.all([
    verifyImmutableFile(sourcePath, meta.sourceHash),
    verifyImmutableFile(artifactPath, meta.codeHash),
  ]);
  return {
    strategyId: meta.strategyId,
    artifactPath,
    sourceHash: meta.sourceHash,
    codeHash: meta.codeHash,
    sdkHash: meta.sdkHash,
    sourceCode: await readFile(sourcePath, "utf8"),
  };
}
