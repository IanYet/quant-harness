import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { readSecret } from "../src/shared/config";
import { imSettings } from "../src/shared/im";
import { loadT3Secrets } from "../src/core/t3-webhook";
import { backtestRun, killSwitch, liveStart, notifySend, planStart, t3Trigger } from "../src/shared/control-client";
import { requestFor, tools } from "../src/mcp/server";
import { parseCliRequest } from "../src/cli/main";
import { effortOptionId, mergeT3ModelSelection, normalizeT3ModelSelection } from "../src/shared/t3-model";

test("v2 config, exchange credentials, one-way IM and T3 webhook secrets load from JSON", async () => {
  const dir = await mkdtemp(join(tmpdir(), "quant-v2-config-"));
  try {
    const secrets = join(dir, "settings");
    await mkdir(secrets, { mode: 0o700 });
    const account = { allowedSymbols: ["BTCUSDT", "SOLUSDT"], risk: { maxLeverage: 20, maxOrdersPerMin: 60 } };
    const fixture = {
      dataDir: "../runtime",
      defaultSymbol: "SOLUSDT",
      symbols: ["BTCUSDT", "SOLUSDT"],
      accounts: { main: account },
      shadow: {
        marketSource: "mainnet",
        accounts: { demo: { allowedSymbols: ["SOLUSDT"], credentialFile: "demo.json" } },
        risk: { maxLeverage: 15, maxOrdersPerMin: 40 },
      },
      im: { telegram: { enabled: true }, feishu: { enabled: true } },
      t3: { enabled: true, dedupCooldownSec: 120, dailyMaxTasks: 30, maxPerRunPerHour: 5 },
    };
    await Promise.all([
      writeFile(join(secrets, "harness.json"), JSON.stringify(fixture)),
      writeFile(join(secrets, "secrets.exchange.json"), JSON.stringify({ accounts: { main: { apiKey: "live-id", apiSecret: "live-sec" } } }), { mode: 0o600 }),
      writeFile(join(secrets, "demo.json"), JSON.stringify({ apiKey: "demo-id", apiSecret: "demo-sec" }), { mode: 0o600 }),
      writeFile(join(secrets, "secrets.im.json"), JSON.stringify({
        telegram: { chatId: -100, botToken: "123:test", messageThreadId: 42 },
        feishu: { webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/test", signingSecret: "sig-sec" },
      }), { mode: 0o600 }),
      writeFile(join(secrets, "secrets.t3.json"), JSON.stringify({
        webhookUrl: "https://t3.example.invalid/webhooks/test-1",
        signingSecret: "hook-secret",
      }), { mode: 0o600 }),
    ]);

    const configPath = fileURLToPath(new URL("../src/shared/config.ts", import.meta.url));
    const imPath = fileURLToPath(new URL("../src/shared/im.ts", import.meta.url));
    const t3Path = fileURLToPath(new URL("../src/core/t3-webhook.ts", import.meta.url));
    const paths = fileURLToPath(new URL("../packages/tools/paths.ts", import.meta.url));
    const run = Bun.spawnSync([process.execPath, "--no-env-file", "-e", [
      "import { config, credentials, dataPath } from " + JSON.stringify(configPath),
      "import { imSettings } from " + JSON.stringify(imPath),
      "import { loadT3Secrets } from " + JSON.stringify(t3Path),
      "import { localDataDirectory } from " + JSON.stringify(paths),
      "const settings = config();",
      "const im = imSettings(settings);",
      "const t3 = loadT3Secrets(settings);",
      "const result = {",
      "  dataDir: dataPath(), sdkDataDir: localDataDirectory(), defaultSymbol: settings.defaultSymbol,",
      "  shadowMarketSource: settings.shadowMarketSource,",
      "  live: credentials(settings, 'live', 'main').apiKey === 'live-id',",
      "  demo: credentials(settings, 'shadow', 'demo').apiKey === 'demo-id',",
      "  telegramOk: im.telegram?.chat === '-100' && im.telegram?.messageThreadId === 42,",
      "  feishuMode: im.feishu?.mode,",
      "  t3Ok: t3?.webhookUrl === 'https://t3.example.invalid/webhooks/test-1' && t3?.signaturePrefix === 'sha256=',",
      "};",
      "process.env.QUANT_DATA_DIR = './deployed';",
      "console.log(JSON.stringify({ ...result, override: config().dataDir, sdkOverride: localDataDirectory() }));",
    ].join("\n")], { cwd: dir, env: { QUANT_CONFIG_PATH: "./settings/harness.json" } });
    expect(run.exitCode).toBe(0);
    expect(JSON.parse(run.stdout.toString())).toEqual({
      dataDir: join(dir, "runtime"),
      sdkDataDir: join(dir, "runtime"),
      defaultSymbol: "SOLUSDT",
      shadowMarketSource: "mainnet",
      live: true,
      demo: true,
      telegramOk: true,
      feishuMode: "webhook",
      t3Ok: true,
      override: join(dir, "deployed"),
      sdkOverride: join(dir, "deployed"),
    });
    expect(() => readSecret(secrets, "../harness.json")).toThrow("Invalid credential filename");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("Feishu supports both Open API app mode and custom webhook mode", async () => {
  const dir = await mkdtemp(join(tmpdir(), "quant-im-v2-"));
  try {
    await writeFile(join(dir, "secrets.im.json"), JSON.stringify({
      feishu: { appId: "cli_1", appSecret: "sec_1", webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", signingSecret: "wh" },
    }), { mode: 0o600 });

    const appCfg = imSettings({ secretsDir: dir, im: { feishu: { enabled: true, alertChatId: "oc_group1" } } });
    expect(appCfg.feishu).toEqual({ mode: "app", appId: "cli_1", appSecret: "sec_1", chat: "oc_group1" });

    const webhookCfg = imSettings({ secretsDir: dir, im: { feishu: { enabled: true, mode: "webhook", alertChatId: "oc_group1" } } });
    expect(webhookCfg.feishu).toEqual({ mode: "webhook", webhook: "https://open.feishu.cn/open-apis/bot/v2/hook/abc", signingSecret: "wh" });

    const t3 = loadT3Secrets({ secretsDir: dir, t3: { enabled: false, dedupCooldownSec: 60, dailyMaxTasks: 10, maxPerRunPerHour: 5 } });
    expect(t3).toBeUndefined();
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("v2 MCP server exposes 11 zero-friction tools with no proposals_decide", () => {
  expect(tools).toHaveLength(11);
  expect(tools.map(t => t.name)).not.toContain("proposals_decide");
  expect(tools.map(t => t.name)).toContain("live_start");
  expect(tools.map(t => t.name)).toContain("plan_start");
  expect(tools.map(t => t.name)).toContain("t3_trigger");

  const liveArgs = { accountId: "main", strategyId: "grid@v1", handoverOrders: "adopt" };
  expect(requestFor("live_start", liveArgs)).toEqual(liveStart(liveArgs));
  const planArgs = { accountId: "main", planPath: "plans/btc-65k.ts", mode: "live" };
  expect(requestFor("plan_start", planArgs)).toEqual(planStart(planArgs));
  const kill = { scope: "main", enabled: true, cancelOpenOrders: true, includeConditional: false };
  expect(requestFor("risk_kill_switch", kill)).toEqual(killSwitch(true, kill));
  expect(requestFor("notify_send", { level: "info", title: "t", body: "b" })).toEqual(notifySend({ level: "info", title: "t", body: "b" }));
  expect(requestFor("t3_trigger", { prompt: "check", dedupKey: "k" })).toEqual(t3Trigger({ prompt: "check", dedupKey: "k" }));
  expect(requestFor("t3_trigger", {
    prompt: "check",
    dedupKey: "k2",
    profile: "fixture-script-profile",
    modelSelection: { provider: "codex", model: "gpt-6.2-sol", options: [{ id: "reasoningEffort", value: "max" }] },
  })).toEqual(t3Trigger({
    prompt: "check",
    dedupKey: "k2",
    profile: "fixture-script-profile",
    modelSelection: { provider: "codex", model: "gpt-6.2-sol", options: [{ id: "reasoningEffort", value: "max" }] },
  }));
  const t3Tool = tools.find(t => t.name === "t3_trigger")!;
  expect(Object.keys(t3Tool.inputSchema.properties)).toContain("profile");
  expect(Object.keys(t3Tool.inputSchema.properties)).toContain("modelSelection");
  expect(requestFor("backtest_run", { draftPath: "a.ts", start: 1, end: 2 })).toEqual(backtestRun({ draftPath: "a.ts", start: 1, end: 2 }));
});

test("T3 model selection helpers, config profiles validation, and CLI t3 trigger flags", async () => {
  expect(effortOptionId("codex")).toBe("reasoningEffort");
  expect(effortOptionId("antigravity")).toBe("thought_level");
  expect(effortOptionId("claudeAgent")).toBe("effort");

  const normalizedRecord = normalizeT3ModelSelection({
    provider: "codex",
    model: "gpt-6.2-sol",
    options: { reasoningEffort: "max" },
  });
  expect(normalizedRecord).toEqual({
    provider: "codex",
    instanceId: "codex",
    model: "gpt-6.2-sol",
    options: [{ id: "reasoningEffort", value: "max" }],
  });

  // Explicit full modelSelection overrides profile cleanly without leaking options across providers
  const cross = mergeT3ModelSelection(normalizedRecord, { model: "gemini-4-neon" });
  expect(cross).toEqual({
    provider: "antigravity",
    instanceId: "antigravity",
    model: "gemini-4-neon",
    options: [],
  });

  // CLI flag parsing for provider/model/effort/options/profile
  const cliCodex = parseCliRequest([
    "t3", "trigger",
    "--provider", "codex",
    "--model", "gpt-6.2-sol",
    "--effort", "max",
    "--title", "Smoke",
    "--dedup-key", "k-codex",
    "--prompt", "check health",
  ]);
  expect(cliCodex.body).toEqual({
    prompt: "check health",
    title: "Smoke",
    dedupKey: "k-codex",
    cooldownSec: undefined,
    context: undefined,
    modelSelection: {
      provider: "codex",
      model: "gpt-6.2-sol",
      options: [{ id: "reasoningEffort", value: "max" }],
    },
  });

  const cliNeon = parseCliRequest([
    "t3", "trigger",
    "--provider", "antigravity",
    "--model", "gemini-4-neon",
    "--effort", "xhigh",
    "--prompt", "analyze",
  ]);
  expect((cliNeon.body as Record<string, unknown>).modelSelection).toEqual({
    provider: "antigravity",
    model: "gemini-4-neon",
    options: [{ id: "thought_level", value: "xhigh" }],
  });

  const cliProfileEffort = parseCliRequest([
    "t3", "trigger",
    "--profile", "fixture-script-profile",
    "--effort", "high",
    "--prompt", "review",
  ]);
  expect(cliProfileEffort.body).toMatchObject({
    profile: "fixture-script-profile",
    effort: "high",
    prompt: "review",
  });

  const cliOptionsJson = parseCliRequest([
    "t3", "trigger",
    "--provider", "codex",
    "--instance-id", "codex-alt",
    "--model", "gpt-6.2-sol",
    "--options", '{"reasoningEffort":"ultra"}',
    "--prompt", "deep",
  ]);
  expect((cliOptionsJson.body as Record<string, unknown>).modelSelection).toEqual({
    provider: "codex",
    instanceId: "codex-alt",
    model: "gpt-6.2-sol",
    options: [{ id: "reasoningEffort", value: "ultra" }],
  });

  // Config loading validates t3.profiles and rejects unknown defaultProfile
  const dir = await mkdtemp(join(tmpdir(), "quant-t3-profiles-"));
  try {
    const configModule = fileURLToPath(new URL("../src/shared/config.ts", import.meta.url));
    await writeFile(join(dir, "good.json"), JSON.stringify({
      t3: {
        enabled: true,
        defaultProfile: "fixture-script-profile",
        profiles: {
          "fixture-script-profile": { provider: "codex", model: "gpt-6.2-sol", options: { reasoningEffort: "max" } },
          "fixture-deep-profile": { provider: "antigravity", instanceId: "antigravity", model: "gemini-4-neon", options: [{ id: "thought_level", value: "xhigh" }] },
        },
      },
    }));
    const okRun = Bun.spawnSync([process.execPath, "--no-env-file", "-e", [
      "import { config } from " + JSON.stringify(configModule),
      "console.log(JSON.stringify(config().t3));",
    ].join("\n")], { cwd: dir, env: { QUANT_CONFIG_PATH: "./good.json" } });
    expect(okRun.exitCode).toBe(0);
    expect(JSON.parse(okRun.stdout.toString())).toMatchObject({
      defaultProfile: "fixture-script-profile",
      profiles: {
        "fixture-script-profile": { provider: "codex", instanceId: "codex", model: "gpt-6.2-sol", options: [{ id: "reasoningEffort", value: "max" }] },
        "fixture-deep-profile": { provider: "antigravity", instanceId: "antigravity", model: "gemini-4-neon", options: [{ id: "thought_level", value: "xhigh" }] },
      },
    });

    await writeFile(join(dir, "bad.json"), JSON.stringify({
      t3: { enabled: true, defaultProfile: "missing-profile", profiles: {} },
    }));
    const badRun = Bun.spawnSync([process.execPath, "--no-env-file", "-e", [
      "import { config } from " + JSON.stringify(configModule),
      "config();",
    ].join("\n")], { cwd: dir, env: { QUANT_CONFIG_PATH: "./bad.json" } });
    expect(badRun.exitCode).not.toBe(0);
    expect(badRun.stderr.toString()).toContain("unknown profile");

    // When symbols is omitted or empty, config derives primary symbols from defaultSymbol + live accounts only (not shadow).
    await writeFile(join(dir, "derived.json"), JSON.stringify({
      defaultSymbol: "SOLUSDT",
      symbols: [],
      accounts: { main: { allowedSymbols: ["SOLUSDT"] } },
      shadow: { accounts: { demo: { allowedSymbols: ["SOLUSDT", "BTCUSDT", "ETHUSDT"] } } },
    }));
    const derivedRun = Bun.spawnSync([process.execPath, "--no-env-file", "-e", [
      "import { config } from " + JSON.stringify(configModule),
      "console.log(JSON.stringify(config().symbols));",
    ].join("\n")], { cwd: dir, env: { QUANT_CONFIG_PATH: "./derived.json" } });
    expect(derivedRun.exitCode).toBe(0);
    expect(JSON.parse(derivedRun.stdout.toString())).toEqual(["SOLUSDT"]);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
