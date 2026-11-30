import { createHmac } from "node:crypto";
import { readSecret, type HarnessConfig } from "./config";
import { flag, integer, oneOf, record, str } from "./http";

export type ImChannel = "telegram" | "feishu";
export type NoticeTone = "blue" | "green" | "orange" | "red";
export type NoticeField = {
  label: string;
  value: string;
  inline?: boolean;
};
export type Notice = {
  level: "info" | "warn" | "critical";
  title: string;
  body: string;
  subtitle?: string;
  summary?: string;
  fields?: NoticeField[];
  detail?: string;
  footer?: string;
  ts?: number;
  tone?: NoticeTone;
  dedupKey?: string;
  cooldownSec?: number;
  count?: number;
};

export type TelegramSettings = {
  botToken: string;
  chat: string;
  messageThreadId?: number;
};

export type FeishuSettings =
  | { mode: "app"; appId: string; appSecret: string; chat: string }
  | { mode: "webhook"; webhook: string; signingSecret?: string };

export function imSettings(cfg: Pick<HarnessConfig, "im" | "secretsDir">) {
  const im = cfg.im;
  const t = record(im.telegram ?? {});
  const f = record(im.feishu ?? {});
  const telegramEnabled = flag(t.enabled, "telegram.enabled");
  const feishuEnabled = flag(f.enabled, "feishu.enabled");
  const useSharedFile = (telegramEnabled && t.credentialFile === undefined) || (feishuEnabled && f.credentialFile === undefined);
  const secrets = useSharedFile ? readSecret(cfg.secretsDir, "secrets.im.json") : {};
  const ts = telegramEnabled && t.credentialFile !== undefined
    ? readSecret(cfg.secretsDir, str(t.credentialFile, "telegram.credentialFile"))
    : record(secrets.telegram ?? {});
  const fs = feishuEnabled && f.credentialFile !== undefined
    ? readSecret(cfg.secretsDir, str(f.credentialFile, "feishu.credentialFile"))
    : record(secrets.feishu ?? {});

  const telegramChat = t.alertChatId === undefined || t.alertChatId === "" ? ts.chatId : t.alertChatId;
  const rawThread = t.messageThreadId ?? ts.messageThreadId;
  const messageThreadId = rawThread === undefined || rawThread === "" || rawThread === null
    ? undefined
    : integer(Number(rawThread), "telegram.messageThreadId", 1);

  const telegram: TelegramSettings | undefined = !telegramEnabled ? undefined : {
    chat: str(typeof telegramChat === "number" && Number.isSafeInteger(telegramChat) ? String(telegramChat) : telegramChat,
      "telegram.alertChatId", /^-?\d+$/),
    botToken: str(ts.botToken, "telegram.botToken", /^\d+:[A-Za-z0-9_-]+$/),
    messageThreadId,
  };

  let feishu: FeishuSettings | undefined;
  if (feishuEnabled) {
    const preferred = f.mode === undefined ? undefined : oneOf(f.mode, "feishu.mode", ["app", "webhook"]);
    const hasApp = Boolean(typeof f.alertChatId === "string" && f.alertChatId.trim() && fs.appId && fs.appSecret);
    const hasWebhook = Boolean(typeof fs.webhook === "string" && fs.webhook.trim());
    if (preferred === "webhook" || (!hasApp && hasWebhook)) {
      const url = new URL(str(fs.webhook, "feishu.webhook"));
      if (url.protocol !== "https:") throw new Error("feishu.webhook must use https");
      const signingSecret = typeof fs.signingSecret === "string" && fs.signingSecret.trim() ? fs.signingSecret : undefined;
      feishu = { mode: "webhook", webhook: url.href, signingSecret };
    } else {
      feishu = {
        mode: "app",
        chat: str(f.alertChatId, "feishu.alertChatId", /^oc_[A-Za-z0-9_-]+$/),
        appId: str(fs.appId, "feishu.appId"),
        appSecret: str(fs.appSecret, "feishu.appSecret"),
      };
    }
  }

  return { telegram, feishu };
}

export type ImSettings = ReturnType<typeof imSettings>;

export async function imJson(url: string, payload: unknown, headers: Record<string, string> = {}) {
  let response: Response;
  try {
    response = await fetch(url, {
      method: "POST",
      redirect: "error",
      signal: AbortSignal.timeout(8500),
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify(payload),
    });
  } catch {
    throw new Error("IM provider did not respond");
  }
  const data = await response.json().catch(() => ({})) as Record<string, unknown>;
  if (!response.ok || data.ok === false || (typeof data.code === "number" && data.code !== 0) ||
      (typeof data.StatusCode === "number" && data.StatusCode !== 0)) {
    throw new Error("IM provider response " + response.status + "/" + String(data.code ?? data.StatusCode ?? data.error_code ?? ""));
  }
  return data;
}

const CN_TIME_FMT = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai",
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hour12: false,
});

export function formatTimeCn(ts?: number): string {
  const parts = CN_TIME_FMT.formatToParts(new Date(ts ?? Date.now()));
  const get = (type: string) => parts.find(p => p.type === type)?.value ?? "";
  return `${get("month")}-${get("day")} ${get("hour")}:${get("minute")}:${get("second")}`;
}

function truncateChars(text: string, maxChars: number): string {
  const chars = Array.from(text);
  if (chars.length <= maxChars) return text;
  return chars.slice(0, Math.max(0, maxChars - 7)).join("") + "…（已截断）";
}

function noticeStyle(notice: Notice): { icon: string; badge: string; template: NoticeTone } {
  if (notice.level === "critical") {
    return { icon: "🔴", badge: "严重", template: notice.tone ?? "red" };
  }
  if (notice.level === "warn") {
    return { icon: "🟠", badge: "预警", template: notice.tone ?? "orange" };
  }
  if (notice.tone === "green") {
    return { icon: "🟢", badge: "完成", template: "green" };
  }
  if (notice.tone === "orange") {
    return { icon: "🟠", badge: "提醒", template: "orange" };
  }
  if (notice.tone === "red") {
    return { icon: "🔴", badge: "提示", template: "red" };
  }
  return { icon: "🔵", badge: "通知", template: "blue" };
}

function noticeHeading(notice: Notice): string {
  const style = noticeStyle(notice);
  const title = notice.title.trim() || "系统通知";
  if (notice.level === "critical" && !/严重|熔断|故障|崩溃|失联/.test(title)) {
    return `【${style.badge}】${title}`;
  }
  if (notice.level === "warn" && !/预警|告警|风控|异常|残留/.test(title)) {
    return `【${style.badge}】${title}`;
  }
  return title;
}

function noticeFooterParts(notice: Notice): string[] {
  const parts: string[] = [`🕐 ${formatTimeCn(notice.ts)}`];
  if (notice.footer?.trim()) parts.push(notice.footer.trim());
  if ((notice.count ?? 1) > 1) parts.push(`已合并 ${notice.count} 次`);
  return parts;
}

function escapeHtml(text: string): string {
  return text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

function escapeLarkText(text: string): string {
  return text.replace(/</g, "＜").replace(/>/g, "＞");
}

function hasStructuredContent(notice: Notice): boolean {
  return Boolean(notice.summary?.trim() || notice.fields?.length || notice.detail?.trim());
}

export function formatNotice(notice: Notice): string {
  const style = noticeStyle(notice);
  const lines: string[] = [`${style.icon} ${noticeHeading(notice)}`];
  if (notice.subtitle?.trim()) lines.push(notice.subtitle.trim());
  if (hasStructuredContent(notice)) {
    if (notice.summary?.trim()) lines.push("", notice.summary.trim());
    if (notice.fields?.length) {
      lines.push("");
      for (const f of notice.fields) lines.push(`• ${f.label}：${f.value}`);
    }
    if (notice.detail?.trim()) lines.push("", notice.detail.trim());
  } else if (notice.body.trim()) {
    lines.push("", notice.body.trim());
  }
  lines.push("", noticeFooterParts(notice).join(" · "));
  return lines.join("\n");
}

export function formatTelegramHtml(notice: Notice): string {
  const style = noticeStyle(notice);
  const blocks: string[] = [];

  const headerLines = [`${style.icon} <b>${escapeHtml(truncateChars(noticeHeading(notice), 180))}</b>`];
  if (notice.subtitle?.trim()) {
    headerLines.push(`<i>${escapeHtml(truncateChars(notice.subtitle.trim(), 180))}</i>`);
  }
  blocks.push(headerLines.join("\n"));

  if (hasStructuredContent(notice)) {
    if (notice.summary?.trim()) {
      blocks.push(`<b>${escapeHtml(truncateChars(notice.summary.trim(), 320))}</b>`);
    }
    if (notice.fields?.length) {
      const rows = notice.fields.map(f => {
        const label = escapeHtml(f.label);
        const val = truncateChars(f.value, 240);
        if (val.includes("\n") || val.length > 48) {
          return `• <b>${label}</b>：${escapeHtml(val)}`;
        }
        return `• <b>${label}</b>：<code>${escapeHtml(val)}</code>`;
      });
      blocks.push(`<blockquote>${rows.join("\n")}</blockquote>`);
    }
    if (notice.detail?.trim()) {
      blocks.push(escapeHtml(truncateChars(notice.detail.trim(), 1800)));
    }
  } else if (notice.body.trim()) {
    blocks.push(escapeHtml(truncateChars(notice.body.trim(), 2800)));
  }

  blocks.push(`<i>${escapeHtml(noticeFooterParts(notice).join(" · "))}</i>`);
  return blocks.join("\n\n");
}

export function buildFeishuCard(notice: Notice): Record<string, unknown> {
  const style = noticeStyle(notice);
  const elements: Record<string, unknown>[] = [];

  if (notice.subtitle?.trim()) {
    elements.push({
      tag: "note",
      elements: [{ tag: "plain_text", content: truncateChars(notice.subtitle.trim(), 180) }],
    });
  }

  if (hasStructuredContent(notice)) {
    if (notice.summary?.trim()) {
      elements.push({
        tag: "div",
        text: {
          tag: "lark_md",
          content: `**${escapeLarkText(truncateChars(notice.summary.trim(), 360))}**`,
        },
      });
    }
    if (notice.fields?.length) {
      const cardFields = notice.fields.map(f => {
        const val = escapeLarkText(truncateChars(f.value, 320));
        const short = f.inline !== false && !val.includes("\n") && val.length <= 28;
        return {
          is_short: short,
          text: {
            tag: "lark_md",
            content: `**${escapeLarkText(f.label)}**\n${val}`,
          },
        };
      });
      elements.push({ tag: "div", fields: cardFields });
    }
    if (notice.detail?.trim()) {
      if (elements.length > 0) elements.push({ tag: "hr" });
      elements.push({
        tag: "div",
        text: {
          tag: "lark_md",
          content: escapeLarkText(truncateChars(notice.detail.trim(), 2400)),
        },
      });
    }
  } else if (notice.body.trim()) {
    elements.push({
      tag: "div",
      text: {
        tag: "lark_md",
        content: escapeLarkText(truncateChars(notice.body.trim(), 3200)),
      },
    });
  }

  elements.push({ tag: "hr" });
  elements.push({
    tag: "note",
    elements: [{ tag: "plain_text", content: noticeFooterParts(notice).join(" · ") }],
  });

  return {
    config: { wide_screen_mode: true, enable_forward: true },
    header: {
      template: style.template,
      title: {
        tag: "plain_text",
        content: `${style.icon} ${truncateChars(noticeHeading(notice), 96)}`,
      },
    },
    elements,
  };
}

export async function sendTelegram(settings: TelegramSettings, notice: Notice) {
  const endpoint = "https://api.telegram.org/bot" + settings.botToken + "/sendMessage";
  const thread = settings.messageThreadId !== undefined ? { message_thread_id: settings.messageThreadId } : {};
  const html = formatTelegramHtml(notice);
  if (Array.from(html).length <= 4000) {
    try {
      return await imJson(endpoint, {
        chat_id: settings.chat,
        text: html,
        parse_mode: "HTML",
        disable_web_page_preview: true,
        ...thread,
      });
    } catch (error) {
      // Fall back to plain text only if Telegram rejects HTML markup (HTTP 400).
      if (!(error instanceof Error) || !error.message.includes("response 400/")) throw error;
    }
  }
  const text = truncateChars(formatNotice(notice), 4000);
  return imJson(endpoint, {
    chat_id: settings.chat,
    text,
    disable_web_page_preview: true,
    ...thread,
  });
}

export class FeishuSender {
  private token?: { value: string; expires: number };
  private flight?: Promise<string>;
  constructor(private readonly cfg: FeishuSettings) {}

  private async access(): Promise<string> {
    if (this.cfg.mode !== "app") throw new Error("Not in Feishu app mode");
    if (this.token && Date.now() < this.token.expires) return this.token.value;
    const { appId, appSecret } = this.cfg;
    this.flight ??= imJson("https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal", {
      app_id: appId,
      app_secret: appSecret,
    }).then(data => {
      const value = str(data.tenant_access_token, "tenant access token");
      this.token = { value, expires: Date.now() + Math.max(0, Number(data.expire ?? 7200) - 90) * 1000 };
      return value;
    }).finally(() => { this.flight = undefined; });
    return this.flight;
  }

  async send(notice: Notice) {
    const card = buildFeishuCard(notice);
    if (this.cfg.mode === "webhook") {
      const payload: Record<string, unknown> = {
        msg_type: "interactive",
        card,
      };
      if (this.cfg.signingSecret) {
        const timestamp = String(Math.floor(Date.now() / 1000));
        payload.timestamp = timestamp;
        payload.sign = createHmac("sha256", `${timestamp}\n${this.cfg.signingSecret}`).digest("base64");
      }
      return imJson(this.cfg.webhook, payload);
    }
    const token = await this.access();
    try {
      return await imJson("https://open.feishu.cn/open-apis/im/v1/messages?receive_id_type=chat_id", {
        receive_id: this.cfg.chat,
        msg_type: "interactive",
        content: JSON.stringify(card),
      }, { authorization: "Bearer " + token });
    } catch (error) {
      this.token = undefined;
      throw error;
    }
  }
}
