import type { NotifyRequest } from "@quant/tools";
import type { Notice, NoticeField, NoticeTone } from "./im";
import { integer, oneOf, record, str } from "./http";

export type RichNotifyRequest = NotifyRequest & Pick<Notice, "subtitle" | "summary" | "fields" | "detail" | "footer" | "tone">;

function parseFields(value: unknown): NoticeField[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) throw new Error("fields must be an array");
  return value.slice(0, 16).map((item, idx) => {
    const r = record(item, `fields[${idx}]`);
    return {
      label: str(r.label, `fields[${idx}].label`, /^[\s\S]{1,60}$/),
      value: str(r.value, `fields[${idx}].value`, /^[\s\S]{1,320}$/),
      inline: typeof r.inline === "boolean" ? r.inline : undefined,
    };
  });
}

export function notification(value: unknown): RichNotifyRequest {
  const v = record(value);
  return {
    level: oneOf(v.level, "level", ["info", "warn", "critical"]),
    title: str(v.title, "title", /^[\s\S]{1,200}$/),
    body: str(v.body, "body", /^[\s\S]{1,6000}$/),
    subtitle: v.subtitle === undefined ? undefined : str(v.subtitle, "subtitle", /^[\s\S]{1,200}$/),
    summary: v.summary === undefined ? undefined : str(v.summary, "summary", /^[\s\S]{1,400}$/),
    fields: parseFields(v.fields),
    detail: v.detail === undefined ? undefined : str(v.detail, "detail", /^[\s\S]{1,4000}$/),
    footer: v.footer === undefined ? undefined : str(v.footer, "footer", /^[\s\S]{1,200}$/),
    tone: v.tone === undefined ? undefined : oneOf(v.tone, "tone", ["blue", "green", "orange", "red"]) as NoticeTone,
    dedupKey: v.dedupKey === undefined ? undefined : str(v.dedupKey, "dedupKey", /^[\s\S]{1,160}$/),
    cooldownSec: v.cooldownSec === undefined ? undefined : integer(v.cooldownSec, "cooldownSec", 0, 86_400),
  };
}
