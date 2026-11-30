import type { NormalizedT3ModelSelection, T3ModelOption } from "@quant/tools";
import { bad, record, str } from "./http";

const PROVIDER_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const MODEL_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$/;
const OPTION_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;
const OPTION_VALUE_PATTERN = /^[\S ]{1,128}$/;

export function inferProviderFromModel(model?: string): string | undefined {
  if (!model) return undefined;
  const lower = model.toLowerCase();
  if (lower.startsWith("gpt-") || lower.startsWith("o1") || lower.startsWith("o3") || lower.startsWith("o4") || lower.includes("codex")) {
    return "codex";
  }
  if (lower.startsWith("gemini-")) return "antigravity";
  if (lower.startsWith("claude-")) return "claudeAgent";
  return undefined;
}

export function effortOptionId(provider?: string): string {
  const lower = (provider ?? "").toLowerCase();
  if (lower === "codex") return "reasoningEffort";
  if (lower === "antigravity") return "thought_level";
  return "effort";
}

export function normalizeT3Options(raw: unknown, label = "options"): T3ModelOption[] {
  if (raw === undefined || raw === null) return [];
  const byId = new Map<string, string>();
  if (Array.isArray(raw)) {
    if (raw.length > 32) bad(label + " exceeds 32 entries");
    for (const item of raw) {
      const entry = record(item, "Expected option object in " + label);
      const id = str(entry.id, label + ".id", OPTION_ID_PATTERN);
      const value = typeof entry.value === "boolean" || typeof entry.value === "number"
        ? String(entry.value)
        : str(entry.value, label + ".value", OPTION_VALUE_PATTERN);
      byId.set(id, value);
    }
  } else {
    const obj = record(raw, "Expected array or object for " + label);
    const entries = Object.entries(obj);
    if (entries.length > 32) bad(label + " exceeds 32 entries");
    for (const [k, v] of entries) {
      if (v === undefined) continue;
      const id = str(k, label + ".id", OPTION_ID_PATTERN);
      const value = typeof v === "boolean" || typeof v === "number"
        ? String(v)
        : str(v, label + "." + k, OPTION_VALUE_PATTERN);
      byId.set(id, value);
    }
  }
  return [...byId.entries()].map(([id, value]) => ({ id, value }));
}

export function normalizeT3ModelSelection(raw: unknown, label = "modelSelection"): NormalizedT3ModelSelection {
  const v = record(raw, "Expected object for " + label);
  const model = str(v.model, label + ".model", MODEL_PATTERN);
  const rawProvider = v.provider === undefined ? undefined : str(v.provider, label + ".provider", PROVIDER_PATTERN);
  const rawInstanceId = v.instanceId === undefined ? undefined : str(v.instanceId, label + ".instanceId", PROVIDER_PATTERN);
  const inferred = rawProvider ?? rawInstanceId ?? inferProviderFromModel(model);
  if (!inferred) bad("Specify provider or instanceId in " + label);
  const provider = rawProvider ?? inferred;
  const instanceId = rawInstanceId ?? provider;
  const options = normalizeT3Options(v.options, label + ".options");
  return { provider, instanceId, model, options };
}

export function mergeT3ModelSelection(
  base: NormalizedT3ModelSelection | undefined,
  override: unknown,
  effort?: string,
): NormalizedT3ModelSelection | undefined {
  if (override === undefined && !effort) {
    return base ? { ...base, options: base.options.map(o => ({ ...o })) } : undefined;
  }
  const ov = override === undefined ? {} : record(override, "Expected object for modelSelection");
  const isFullOverride = ov.model !== undefined;
  const resolvedBase = isFullOverride ? undefined : base;
  const modelVal = isFullOverride ? str(ov.model, "modelSelection.model", MODEL_PATTERN) : resolvedBase?.model;
  if (!modelVal) bad("modelSelection.model is required");

  const rawProvider = ov.provider === undefined ? undefined : str(ov.provider, "modelSelection.provider", PROVIDER_PATTERN);
  const rawInstanceId = ov.instanceId === undefined ? undefined : str(ov.instanceId, "modelSelection.instanceId", PROVIDER_PATTERN);
  const resolvedProvider = rawProvider ?? rawInstanceId ?? resolvedBase?.provider ?? inferProviderFromModel(modelVal);
  if (!resolvedProvider) bad("Specify provider or instanceId in modelSelection");
  const provider = rawProvider ?? resolvedProvider;
  const instanceId = rawInstanceId ?? (rawProvider ? rawProvider : (resolvedBase && resolvedBase.provider === provider ? resolvedBase.instanceId : provider));

  const optionMap = new Map<string, string>();
  if (resolvedBase && resolvedBase.provider === provider) {
    for (const opt of resolvedBase.options) optionMap.set(opt.id, opt.value);
  }
  if (ov.options !== undefined) {
    for (const opt of normalizeT3Options(ov.options, "modelSelection.options")) {
      optionMap.set(opt.id, opt.value);
    }
  }
  if (effort !== undefined) {
    const cleanEffort = str(effort, "effort", OPTION_VALUE_PATTERN);
    optionMap.set(effortOptionId(provider), cleanEffort);
  }
  return {
    provider,
    instanceId,
    model: modelVal,
    options: [...optionMap.entries()].map(([id, value]) => ({ id, value })),
  };
}
