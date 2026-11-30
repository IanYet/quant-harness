import type { Database } from "bun:sqlite";
import { FeishuSender, sendTelegram } from "../shared/im";
import type { ImChannel, ImSettings, Notice } from "../shared/im";
import type { Issue } from "./probes";

function issueCategory(key: string): string {
  if (key.startsWith("service:")) return "核心进程";
  if (key.startsWith("core:loop")) return "事件循环";
  if (key.startsWith("core:notify")) return "通知通道";
  if (key.startsWith("market:")) return "公共行情流";
  if (key.startsWith("account:")) return "账户私有流";
  if (key.startsWith("run:")) return "托管脚本";
  if (key.startsWith("storage:")) return "存储与磁盘";
  if (key.startsWith("emergency:")) return "应急保护";
  return "系统巡检";
}

function splitMessage(message: string): { summary: string; detail?: string } {
  const [first, ...rest] = message.split("\n");
  const detail = rest.join("\n").trim();
  return { summary: first.trim(), detail: detail || undefined };
}

export class FallbackAlerts {
  private readonly feishu?: FeishuSender;
  private readonly channels: ImChannel[];

  constructor(private readonly im: ImSettings, private readonly db: Database) {
    this.feishu = im.feishu && new FeishuSender(im.feishu);
    this.channels = [...(im.telegram ? ["telegram" as const] : []), ...(im.feishu ? ["feishu" as const] : [])];
  }

  update(issues: Issue[], now = Date.now()) {
    const current = new Map(issues.map(issue => [issue.key, issue]));
    const previous = this.db.query<{ key: string; message: string; next_send: number }, []>("SELECT * FROM incidents").all();
    this.db.transaction(() => {
      for (const item of previous) if (!current.has(item.key)) {
        const { summary, detail } = splitMessage(item.message);
        this.enqueue({
          level: "info",
          tone: "green",
          title: "系统监控已恢复",
          subtitle: "Watchdog 独立巡检",
          summary: `${issueCategory(item.key)}已恢复正常`,
          fields: [
            { label: "监测项", value: issueCategory(item.key) },
            { label: "原故障", value: summary, inline: false },
          ],
          detail,
          body: item.message,
          footer: "Watchdog 兜底监控",
          ts: now,
        }, now);
        this.db.query("DELETE FROM incidents WHERE key=?").run(item.key);
      }
      const ready = new Map(previous.map(item => [item.key, item.next_send]));
      for (const issue of current.values()) {
        if (now < (ready.get(issue.key) ?? 0)) continue;
        const { summary, detail } = splitMessage(issue.message);
        this.enqueue({
          level: issue.level,
          title: issue.level === "critical" ? "系统监控严重告警" : "系统监控预警",
          subtitle: "Watchdog 独立巡检",
          summary,
          fields: [
            { label: "监测项", value: issueCategory(issue.key) },
            { label: "状态", value: issue.level === "critical" ? "异常（需关注）" : "波动/降级" },
          ],
          detail,
          body: issue.message,
          footer: "Watchdog 兜底监控 · 持续异常每 5 分钟提醒",
          ts: now,
        }, now);
        this.db.query("INSERT INTO incidents VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET message=excluded.message,next_send=excluded.next_send")
          .run(issue.key, issue.message, now + 300_000);
      }
    }).immediate();
  }

  private enqueue(note: Notice, now: number) {
    console.log(note.title, note.body);
    for (const channel of this.channels) {
      this.db.query("INSERT INTO fallback_outbox(channel,note,due) VALUES (?,?,?)").run(channel, JSON.stringify(note), now);
    }
  }

  async deliver(signal: AbortSignal) {
    while (!signal.aborted) {
      const row = this.db.query<{ id: number; channel: ImChannel; note: string; attempts: number }, [number]>(
        "SELECT * FROM fallback_outbox WHERE due<=? ORDER BY due,id LIMIT 1",
      ).get(Date.now());
      if (!row) { await Bun.sleep(500); continue; }
      try {
        const note = JSON.parse(row.note) as Notice;
        if (row.channel === "feishu" && this.feishu) await this.feishu.send(note);
        if (row.channel === "telegram" && this.im.telegram) await sendTelegram(this.im.telegram, note);
        this.db.query("DELETE FROM fallback_outbox WHERE id=?").run(row.id);
      } catch (error) {
        console.warn("Independent alert delivery delayed", row.channel, (error as Error).message);
        this.db.query("UPDATE fallback_outbox SET attempts=attempts+1,due=? WHERE id=?")
          .run(Date.now() + Math.min(300, 2 ** Math.min(row.attempts + 1, 10)) * 1000, row.id);
      }
    }
  }
}
