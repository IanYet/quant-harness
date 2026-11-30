import type { Database } from "bun:sqlite";
import type { BusEvent } from "../shared/events";
import { sha256 } from "../shared/fs";
import { FeishuSender, sendTelegram } from "../shared/im";
import type { ImChannel, ImSettings, Notice, NoticeField, NoticeTone } from "../shared/im";

const PRIORITY: Record<Notice["level"], number> = {
  critical: 0,
  warn: 1,
  info: 2,
};

function strVal(v: unknown): string | undefined {
  if (typeof v === "string") return v.trim() || undefined;
  if (typeof v === "number" && Number.isFinite(v)) return String(v);
  return undefined;
}

function numVal(v: unknown): number | undefined {
  const n = typeof v === "number" ? v : typeof v === "string" && v.trim() ? Number(v) : NaN;
  return Number.isFinite(n) ? n : undefined;
}

function rec(v: unknown): Record<string, unknown> | undefined {
  return v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : undefined;
}

function fmtNum(n: number, maxDecimals = 6): string {
  const fixed = n.toFixed(maxDecimals).replace(/\.?0+$/, "");
  return fixed === "-0" ? "0" : fixed;
}

function fmtUsd(n: number): string {
  return n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function fmtSignedUsd(n: number): string {
  const sign = n > 0 ? "+" : n < 0 ? "-" : "";
  return sign + fmtUsd(Math.abs(n));
}

function modeLabel(mode: unknown): string {
  if (mode === "live") return "实盘";
  if (mode === "shadow") return "模拟";
  if (mode === "watcher") return "观察者";
  return strVal(mode) ?? "实盘";
}

function runKindLabel(kind: unknown): string {
  if (kind === "strategy") return "长期策略";
  if (kind === "plan") return "战术计划";
  if (kind === "watcher") return "观察者";
  return strVal(kind) ?? "托管脚本";
}

function sideLabel(side: unknown, positionSide: unknown): string {
  const s = String(side ?? "").toUpperCase();
  const ps = String(positionSide ?? "").toUpperCase();
  if (s === "BUY" && ps === "LONG") return "买入开多";
  if (s === "SELL" && ps === "LONG") return "卖出平多";
  if (s === "SELL" && ps === "SHORT") return "卖出开空";
  if (s === "BUY" && ps === "SHORT") return "买入平空";
  if (s === "BUY") return "买入";
  if (s === "SELL") return "卖出";
  return s || "未知方向";
}

function orderTypeLabel(type: unknown): string {
  const map: Record<string, string> = {
    MARKET: "市价单",
    LIMIT: "限价单",
    STOP_MARKET: "市价止损",
    STOP: "限价止损",
    TAKE_PROFIT_MARKET: "市价止盈",
    TAKE_PROFIT: "限价止盈",
    TRAILING_STOP_MARKET: "追踪止损",
  };
  const key = String(type ?? "").toUpperCase();
  return map[key] ?? (key || "条件单");
}

function algoStatusLabel(status: unknown): string {
  const map: Record<string, string> = {
    TRIGGERING: "触发中",
    TRIGGERED: "已触发",
    FINISHED: "已完成",
    REJECTED: "已拒绝",
  };
  const key = String(status ?? "").toUpperCase();
  return map[key] ?? key;
}

function sourceLabel(source: unknown, strategyId?: string, runId?: string): string {
  if (source === "strategy") return strategyId ? `策略 ${strategyId}` : runId ? `策略运行 ${runId}` : "策略";
  if (source === "manual") return "手动交易";
  if (source === "external") return "外部/交易所";
  return strVal(source) ?? "系统";
}

function targetLabel(target: unknown): string | undefined {
  const t = rec(target);
  if (!t) return undefined;
  return strVal(t.strategyId) ?? strVal(t.planName) ?? strVal(t.draftPath) ?? strVal(t.entryPath);
}

function manualActionLabel(action: unknown): string {
  const map: Record<string, string> = {
    openLong: "开多",
    closeLong: "平多",
    openShort: "开空",
    closeShort: "平空",
    buy: "买入",
    sell: "卖出",
  };
  const k = strVal(action);
  return k ? (map[k] ?? k) : "";
}

function composePlainBody(summary: string | undefined, fields: NoticeField[], detail?: string): string {
  const lines: string[] = [];
  if (summary) lines.push(summary);
  for (const f of fields) lines.push(`${f.label}：${f.value}`);
  if (detail) lines.push(detail);
  return lines.join("\n");
}

function buildSubtitle(mode: unknown, accountId: unknown, extra?: string): string | undefined {
  const parts: string[] = [];
  if (mode) parts.push(modeLabel(mode));
  if (strVal(accountId)) parts.push(`账户 ${strVal(accountId)}`);
  if (extra) parts.push(extra);
  return parts.length ? parts.join(" · ") : undefined;
}

function makeNotice(opts: {
  level: Notice["level"];
  title: string;
  subtitle?: string;
  summary?: string;
  fields?: NoticeField[];
  detail?: string;
  footer?: string;
  ts?: number;
  tone?: NoticeTone;
  dedupKey?: string;
  cooldownSec?: number;
}): Notice {
  const fields = (opts.fields ?? []).filter(f => f.value.trim().length > 0);
  return {
    level: opts.level,
    title: opts.title,
    body: composePlainBody(opts.summary, fields, opts.detail) || opts.title,
    subtitle: opts.subtitle,
    summary: opts.summary,
    fields: fields.length ? fields : undefined,
    detail: opts.detail,
    footer: opts.footer,
    ts: opts.ts,
    tone: opts.tone,
    dedupKey: opts.dedupKey,
    cooldownSec: opts.cooldownSec,
  };
}

function formatExposureDetail(ordersRaw: unknown, positionsRaw: unknown): { summary: string; fields: NoticeField[]; detail?: string } {
  const openOrders = Array.isArray(ordersRaw) ? ordersRaw : [];
  const posObj = rec(positionsRaw) ?? {};
  const activePositions: string[] = [];
  for (const [sym, pairRaw] of Object.entries(posObj)) {
    const pair = rec(pairRaw);
    if (!pair) continue;
    for (const [legKey, legCn] of [["long", "多仓"], ["short", "空仓"]] as const) {
      const leg = rec(pair[legKey]);
      const qty = numVal(leg?.qty) ?? 0;
      if (qty > 0) {
        const entry = numVal(leg?.entryPrice);
        const upnl = numVal(leg?.unrealizedPnl);
        const parts = [`${sym} ${legCn} ${fmtNum(qty)}`];
        if (entry && entry > 0) parts.push(`均价 ${fmtNum(entry)}`);
        if (upnl !== undefined && upnl !== 0) parts.push(`浮盈 ${fmtSignedUsd(upnl)} USDT`);
        activePositions.push("• " + parts.join(" · "));
      }
    }
  }
  const fields: NoticeField[] = [
    { label: "残留持仓", value: `${activePositions.length} 笔` },
    { label: "未撤挂单", value: `${openOrders.length} 笔` },
  ];
  const summary = `停机后仍有 ${activePositions.length} 笔持仓、${openOrders.length} 笔挂单，请确认是否需要人工处理`;
  const detailLines = [...activePositions];
  if (openOrders.length) {
    for (const oRaw of openOrders.slice(0, 6)) {
      const o = rec(oRaw);
      if (!o) continue;
      const sym = strVal(o.symbol) ?? "";
      const side = sideLabel(o.side, o.positionSide);
      const qty = o.closePosition ? "全部平仓" : (numVal(o.qty) !== undefined ? fmtNum(numVal(o.qty)!) : "");
      const px = numVal(o.triggerPrice) ?? numVal(o.price);
      detailLines.push(`• 挂单 ${sym} ${orderTypeLabel(o.type)} ${side} ${qty}${px ? " @ " + fmtNum(px) : ""}`.trim());
    }
    if (openOrders.length > 6) detailLines.push(`• …另余 ${openOrders.length - 6} 笔挂单`);
  }
  return { summary, fields, detail: detailLines.length ? detailLines.join("\n") : undefined };
}

export function buildEventNotice(event: BusEvent): Notice | null {
  const p = event.payload;
  if (event.topic === "sys.notify") {
    if (p._enqueued === true) return null;
    const runId = strVal(p.runId);
    const accountId = strVal(p.accountId);
    const subtitle = strVal(p.subtitle) ?? (runId || accountId ? [runId ? `脚本 ${runId}` : undefined, accountId ? `账户 ${accountId}` : undefined].filter(Boolean).join(" · ") : undefined);
    const title = String(p.title ?? "系统通知");
    const body = String(p.body ?? "");
    return {
      level: (p.level as Notice["level"]) ?? "info",
      title,
      body,
      subtitle,
      summary: strVal(p.summary),
      fields: Array.isArray(p.fields) ? (p.fields as NoticeField[]) : undefined,
      detail: strVal(p.detail),
      footer: strVal(p.footer) ?? (runId ? `来源：脚本 ${runId}` : undefined),
      ts: event.ts,
      tone: (p.tone as NoticeTone | undefined),
      dedupKey: (runId ?? "core") + ":" + (p.dedupKey ? String(p.dedupKey) : sha256(title + "\n" + body)),
      cooldownSec: typeof p.cooldownSec === "number" ? p.cooldownSec : undefined,
    };
  }

  const interesting =
    event.topic === "trade.fill" || event.topic === "shadow.fill" ||
    event.topic === "trade.algo_order" || event.topic === "shadow.algo_order" ||
    event.topic === "trade.risk_reject" || event.topic === "shadow.risk_reject" ||
    event.topic === "sys.kill_switch" || event.topic === "sys.alert" ||
    event.topic === "sys.run_lifecycle";
  if (!interesting) return null;
  if (p.historical === true) return null;
  if ((event.topic.endsWith(".fill") || event.topic.endsWith(".algo_order")) && Date.now() - event.ts > 5 * 60_000) return null;
  if (event.topic.endsWith(".algo_order") && !["TRIGGERING", "TRIGGERED", "FINISHED", "REJECTED"].includes(String(p.status))) return null;
  if (event.topic === "sys.run_lifecycle" && !["completed", "failed", "interrupted"].includes(String(p.status))) return null;
  if (event.topic === "sys.run_lifecycle" && p.status === "completed" && !p.notifyOnComplete) return null;

  const dedupKey = event.topic + ":" + [
    p.accountId, p.runId, p.symbol, p.code, p.tradeId, p.algoId, p.status, p.enabled, p.scope, p.title,
  ].join(":");

  const isShadow = event.topic.startsWith("shadow.");
  const mode = strVal(p.mode) ?? (isShadow ? "shadow" : "live");
  const accountId = strVal(p.accountId);
  const symbol = strVal(p.symbol);

  // 1. 成交回报
  if (event.topic === "trade.fill" || event.topic === "shadow.fill") {
    const qty = numVal(p.qty);
    const price = numVal(p.price);
    const fee = numVal(p.fee);
    const feeAsset = strVal(p.feeAsset) ?? "USDT";
    const rpnl = numVal(p.realizedPnl);
    const action = sideLabel(p.side, p.positionSide);
    const summaryParts = [action];
    if (qty !== undefined) summaryParts.push(fmtNum(qty));
    if (price !== undefined && price > 0) summaryParts.push(`@ ${fmtNum(price)}`);
    const fields: NoticeField[] = [];
    if (qty !== undefined && price !== undefined && price > 0) {
      fields.push({ label: "成交额", value: `${fmtUsd(qty * price)} USDT` });
    }
    if (rpnl !== undefined && rpnl !== 0) {
      fields.push({ label: "已实现盈亏", value: `${fmtSignedUsd(rpnl)} USDT` });
    }
    if (fee !== undefined && fee > 0) {
      fields.push({ label: "手续费", value: `${fmtNum(fee, 4)} ${feeAsset}` });
    }
    fields.push({ label: "来源", value: sourceLabel(p.source, strVal(p.strategyId), strVal(p.runId)) });
    if (strVal(p.tradeId)) fields.push({ label: "成交号", value: strVal(p.tradeId)! });
    if (strVal(p.exchangeOrderId)) fields.push({ label: "订单号", value: strVal(p.exchangeOrderId)! });

    const tone: NoticeTone = rpnl !== undefined && rpnl > 0 ? "green" : "blue";
    return makeNotice({
      level: "info",
      tone,
      title: `${isShadow ? "模拟成交" : "成交通知"}${symbol ? " · " + symbol : ""}`,
      subtitle: buildSubtitle(mode, accountId),
      summary: summaryParts.join(" "),
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  // 2. 条件单 / Algo 单关键状态
  if (event.topic === "trade.algo_order" || event.topic === "shadow.algo_order") {
    const status = String(p.status ?? "").toUpperCase();
    const statusCn = algoStatusLabel(status);
    const typeCn = orderTypeLabel(p.type);
    const action = sideLabel(p.side, p.positionSide);
    const triggerPrice = numVal(p.triggerPrice);
    const price = numVal(p.price);
    const qty = numVal(p.qty);
    const closePos = p.closePosition === true;
    const summaryParts = [typeCn, action];
    if (closePos) summaryParts.push("全部平仓");
    else if (qty !== undefined) summaryParts.push(fmtNum(qty));
    if (triggerPrice !== undefined && triggerPrice > 0) summaryParts.push(`触发价 ${fmtNum(triggerPrice)}`);

    const fields: NoticeField[] = [
      { label: "状态", value: statusCn },
      { label: "数量", value: closePos ? "全部平仓" : (qty !== undefined ? fmtNum(qty) : "—") },
    ];
    if (triggerPrice !== undefined && triggerPrice > 0) fields.push({ label: "触发价", value: fmtNum(triggerPrice) });
    if (price !== undefined && price > 0) fields.push({ label: "委托价", value: fmtNum(price) });
    fields.push({ label: "来源", value: sourceLabel(p.source, strVal(p.strategyId), strVal(p.runId)) });
    if (strVal(p.algoId)) fields.push({ label: "条件单号", value: strVal(p.algoId)! });

    return makeNotice({
      level: status === "REJECTED" ? "warn" : "info",
      tone: status === "FINISHED" ? "green" : status === "REJECTED" ? "orange" : "blue",
      title: `${isShadow ? "模拟条件单" : "条件单"}${statusCn}${symbol ? " · " + symbol : ""}`,
      subtitle: buildSubtitle(mode, accountId),
      summary: summaryParts.join(" · "),
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  // 3. 风控拦截
  if (event.topic === "trade.risk_reject" || event.topic === "shadow.risk_reject") {
    const reason = strVal(p.reason) ?? "触发风控限制";
    const fields: NoticeField[] = [];
    if (strVal(p.code)) fields.push({ label: "风控码", value: strVal(p.code)! });
    fields.push({ label: "来源", value: sourceLabel(p.source, strVal(p.strategyId), strVal(p.runId)) });
    if (strVal(p.clientOrderId)) fields.push({ label: "客户单号", value: strVal(p.clientOrderId)! });
    return makeNotice({
      level: "warn",
      title: `${isShadow ? "模拟风控拦截" : "风控拦截"}${symbol ? " · " + symbol : ""}`,
      subtitle: buildSubtitle(mode, accountId),
      summary: reason,
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  // 4. 熔断开关
  if (event.topic === "sys.kill_switch") {
    const enabled = Boolean(p.enabled);
    const scope = strVal(p.scope) ?? "global";
    const scopeCn = scope === "global" ? "全局所有账户" : `账户 ${scope}`;
    const cancelText = p.cancel
      ? (p.includeConditional ? "是（含条件单）" : "是（普通挂单）")
      : "否";
    const fields: NoticeField[] = [
      { label: "作用范围", value: scopeCn },
      { label: "状态", value: enabled ? "已开启（禁止开仓）" : "已解除（恢复交易）" },
      { label: "联动撤单", value: cancelText },
    ];
    if (strVal(p.actor)) fields.push({ label: "操作人", value: strVal(p.actor)! });
    if (strVal(p.reason)) fields.push({ label: "原因", value: strVal(p.reason)!, inline: false });
    return makeNotice({
      level: "critical",
      tone: enabled ? "red" : "green",
      title: enabled ? "熔断开关已开启" : "熔断开关已解除",
      subtitle: scopeCn,
      summary: enabled ? `${scopeCn} 已进入熔断保护状态` : `${scopeCn} 已解除熔断保护`,
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  // 5. 托管脚本生命周期
  if (event.topic === "sys.run_lifecycle") {
    const status = String(p.status ?? "");
    const kindCn = runKindLabel(p.runKind);
    const target = targetLabel(p.target);
    const runId = strVal(p.runId);
    const fields: NoticeField[] = [
      { label: "类型", value: kindCn },
    ];
    if (target) fields.push({ label: "目标", value: target });
    if (runId) fields.push({ label: "运行 ID", value: runId });

    if (status === "completed") {
      const level = (p.level as Notice["level"]) ?? "info";
      const rawTitle = strVal(p.title);
      const title = !rawTitle || /^Run completed \(/.test(rawTitle) ? `${kindCn}已完成` : rawTitle;
      const comp = rec(p.completionSummary);
      const summary = strVal(comp?.reason) ?? strVal(comp?.note) ?? `${kindCn}已按预期完工退场，账户锁已释放`;
      if (comp) {
        let added = 0;
        for (const [k, v] of Object.entries(comp)) {
          if (k === "reason" || k === "note" || v === null || v === undefined) continue;
          if (added >= 6) break;
          fields.push({ label: k, value: typeof v === "object" ? JSON.stringify(v) : String(v) });
          added++;
        }
      }
      return makeNotice({
        level,
        tone: level === "info" ? "green" : undefined,
        title,
        subtitle: buildSubtitle(mode, accountId),
        summary,
        fields,
        ts: event.ts,
        dedupKey,
      });
    }

    const isFailed = status === "failed";
    if (numVal(p.restartCount) !== undefined && numVal(p.restartCount)! > 0) {
      fields.push({ label: "重启次数", value: `${p.restartCount} 次` });
    }
    return makeNotice({
      level: isFailed ? "critical" : "info",
      tone: isFailed ? "red" : "orange",
      title: isFailed ? `${kindCn}异常终止` : `${kindCn}已中断`,
      subtitle: buildSubtitle(mode, accountId),
      summary: isFailed ? `${target ?? runId ?? kindCn} 运行失败，请检查日志` : `${target ?? runId ?? kindCn} 已被中断停止`,
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  // 6. sys.alert 系统与手动告警
  const rawTitle = strVal(p.title) ?? "系统告警";
  const level: Notice["level"] = p.level === "critical" ? "critical" : p.level === "warn" ? "warn" : "info";

  if (rawTitle === "Manual trade operation executed") {
    const cmd = strVal(p.command);
    const cmdMap: Record<string, string> = {
      submit: "手动下单",
      cancel: "手动撤单",
      "cancel-all": "手动全撤",
      leverage: "调整杠杆",
    };
    const cmdCn = cmd ? (cmdMap[cmd] ?? cmd) : "手动操作";
    const order = rec(p.order);
    const args = rec(p.args);
    const sym = strVal(order?.symbol) ?? strVal(args?.symbol) ?? symbol;
    const fields: NoticeField[] = [{ label: "操作类型", value: cmdCn }];
    if (sym) fields.push({ label: "合约", value: sym });
    let summary = `${cmdCn}${sym ? " · " + sym : ""}`;

    if (cmd === "submit" && order) {
      const act = manualActionLabel(order.action) || sideLabel(order.side, order.positionSide);
      const typeCn = orderTypeLabel(order.type);
      const qty = order.closePosition ? "全部平仓" : (numVal(order.qty) !== undefined ? fmtNum(numVal(order.qty)!) : "");
      const px = numVal(order.triggerPrice) ?? numVal(order.price);
      summary = `${act} ${typeCn} ${qty}${px ? " @ " + fmtNum(px) : ""}`.trim();
      fields.push({ label: "委托类型", value: typeCn });
      if (qty) fields.push({ label: "数量", value: qty });
      if (px) fields.push({ label: order.triggerPrice ? "触发价" : "价格", value: fmtNum(px) });
    } else if (cmd === "leverage" && args) {
      const lev = numVal(args.leverage);
      if (lev !== undefined) {
        summary = `${sym ?? ""} 杠杆已调整为 ${lev}x`.trim();
        fields.push({ label: "目标杠杆", value: `${lev}x` });
      }
    } else if (cmd === "cancel-all" && args) {
      fields.push({ label: "含条件单", value: args.includeConditional ? "是" : "否" });
    }
    if (strVal(p.actor)) fields.push({ label: "操作人", value: strVal(p.actor)! });
    if (strVal(p.reason)) fields.push({ label: "备注", value: strVal(p.reason)!, inline: false });

    return makeNotice({
      level: "warn",
      title: `手动交易已执行${sym ? " · " + sym : ""}`,
      subtitle: buildSubtitle(mode, accountId),
      summary,
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Managed run crashed — scheduling backoff restart") {
    const kindCn = runKindLabel(p.runKind);
    const backoffSec = numVal(p.backoffMs) !== undefined ? Math.round(numVal(p.backoffMs)! / 1000) : undefined;
    const fields: NoticeField[] = [
      { label: "类型", value: kindCn },
      ...(strVal(p.runId) ? [{ label: "运行 ID", value: strVal(p.runId)! }] : []),
      ...(numVal(p.exitCode) !== undefined ? [{ label: "退出码", value: String(p.exitCode) }] : []),
      ...(numVal(p.restarts) !== undefined ? [{ label: "重启次数", value: `${p.restarts} / ${p.maxRestarts ?? "?"}` }] : []),
      ...(backoffSec !== undefined ? [{ label: "退避等待", value: `${backoffSec} 秒` }] : []),
    ];
    return makeNotice({
      level: "critical",
      title: "托管脚本崩溃 · 准备退避重启",
      subtitle: buildSubtitle(mode, accountId),
      summary: `${kindCn}异常退出，将在 ${backoffSec ?? "?"} 秒后自动重启`,
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Managed run restart breaker tripped") {
    const kindCn = runKindLabel(p.runKind);
    const fields: NoticeField[] = [
      { label: "类型", value: kindCn },
      ...(strVal(p.runId) ? [{ label: "运行 ID", value: strVal(p.runId)! }] : []),
      ...(numVal(p.exitCode) !== undefined ? [{ label: "退出码", value: String(p.exitCode) }] : []),
      ...(numVal(p.restarts) !== undefined ? [{ label: "累计崩溃", value: `${p.restarts} 次（上限 ${p.maxRestarts ?? "?"}）` }] : []),
    ];
    return makeNotice({
      level: "critical",
      title: "托管脚本触发重启熔断",
      subtitle: buildSubtitle(mode, accountId),
      summary: `${kindCn}连续崩溃达到上限，已停止自动重启并释放账户锁`,
      fields,
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Stopped strategy left exchange exposure") {
    const exp = formatExposureDetail(p.orders, p.positions);
    const fields: NoticeField[] = [
      ...(strVal(p.runId) ? [{ label: "运行 ID", value: strVal(p.runId)! }] : []),
      ...exp.fields,
    ];
    return makeNotice({
      level: "warn",
      title: "停机后存在残留持仓或挂单",
      subtitle: buildSubtitle(mode, accountId),
      summary: exp.summary,
      fields,
      detail: exp.detail,
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Managed run requires reconciliation") {
    return makeNotice({
      level: "critical",
      title: "托管脚本对账异常",
      subtitle: buildSubtitle(mode, accountId),
      summary: "托管运行状态同步失败，请检查脚本与账户状态",
      fields: strVal(p.runId) ? [{ label: "运行 ID", value: strVal(p.runId)! }] : [],
      detail: strVal(p.body),
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Order result unknown") {
    return makeNotice({
      level: "critical",
      title: `下单结果未知${symbol ? " · " + symbol : ""}`,
      subtitle: buildSubtitle(mode, accountId),
      summary: "交易所未返回明确下单结果，请立即核对挂单与持仓",
      fields: [
        ...(symbol ? [{ label: "合约", value: symbol }] : []),
        ...(strVal(p.exchangeClientId) ? [{ label: "追踪单号", value: strVal(p.exchangeClientId)! }] : []),
      ],
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Kill switch cancellation incomplete") {
    return makeNotice({
      level: "critical",
      title: "熔断联动撤单未完全成功",
      subtitle: buildSubtitle(mode, accountId),
      summary: "开启熔断后自动撤单出现报错，请人工检查剩余挂单",
      detail: strVal(p.body),
      ts: event.ts,
      dedupKey,
    });
  }

  if (rawTitle === "Binance account needs reconciliation") {
    return makeNotice({
      level: "warn",
      title: "币安账户连接/对账异常",
      subtitle: buildSubtitle(mode, accountId),
      summary: "私有行情流断开或账户同步出错，系统正在自动重连",
      detail: strVal(p.body),
      ts: event.ts,
      dedupKey,
    });
  }

  const genericFields: NoticeField[] = [];
  if (accountId) genericFields.push({ label: "账户", value: accountId });
  if (symbol) genericFields.push({ label: "合约", value: symbol });
  if (strVal(p.runId)) genericFields.push({ label: "运行 ID", value: strVal(p.runId)! });
  const detail = strVal(p.body) ?? JSON.stringify(p).slice(0, 2000);
  return makeNotice({
    level,
    title: rawTitle,
    subtitle: buildSubtitle(mode, accountId),
    fields: genericFields,
    detail,
    ts: event.ts,
    dedupKey,
  });
}

type OutboxRow = {
  id: number;
  channel: ImChannel;
  priority: number;
  note_json: string;
  count: number;
  attempts: number;
  due: number;
};

export type SenderHooks = {
  telegram?: (notice: Notice) => Promise<unknown>;
  feishu?: (notice: Notice) => Promise<unknown>;
};

export class CoreNotifier {
  private feishu?: FeishuSender;
  private im: ImSettings;
  private channels: ImChannel[];
  private readonly customSenders?: SenderHooks;

  constructor(private readonly db: Database, im: ImSettings, customSenders?: SenderHooks) {
    this.im = im;
    this.customSenders = customSenders;
    this.feishu = im.feishu && new FeishuSender(im.feishu);
    this.channels = this.computeChannels(im, customSenders);
  }

  private computeChannels(im: ImSettings, custom?: SenderHooks): ImChannel[] {
    const out: ImChannel[] = [];
    if (custom?.telegram || im.telegram) out.push("telegram");
    if (custom?.feishu || im.feishu) out.push("feishu");
    return out;
  }

  reload(im: ImSettings) {
    this.im = im;
    this.feishu = im.feishu && new FeishuSender(im.feishu);
    this.channels = this.computeChannels(im, this.customSenders);
  }

  enqueue(note: Notice, now = Date.now(), channels = this.channels): { queued: boolean; channels: ImChannel[] } {
    if (!channels.length) return { queued: false, channels: [] };
    const priority = PRIORITY[note.level];
    const stamped: Notice = note.ts === undefined ? { ...note, ts: now } : note;
    this.db.transaction(() => {
      for (const channel of channels) {
        const key = channel + ":" + (stamped.dedupKey ?? sha256(stamped.title + "\n" + stamped.body));
        const previous = this.db.query<{ expires: number; note_id: number; suppressed: number }, [string]>(
          "SELECT expires,note_id,suppressed FROM notify_cooldown WHERE key=?",
        ).get(key);
        if (previous && now < previous.expires) {
          const updated = this.db.query(
            "UPDATE notify_outbox SET count=count+1,priority=MIN(priority,?) WHERE id=? AND sent IS NULL",
          ).run(priority, previous.note_id);
          if (!updated.changes) {
            this.db.query("UPDATE notify_cooldown SET suppressed=suppressed+1 WHERE key=?").run(key);
          }
          continue;
        }
        const count = 1 + (previous?.suppressed ?? 0);
        const { lastInsertRowid } = this.db.query(
          "INSERT INTO notify_outbox(channel,priority,note_json,count,due) VALUES (?,?,?,?,?)",
        ).run(channel, priority, JSON.stringify(stamped), count, now);
        this.db.query(
          "INSERT INTO notify_cooldown(key,expires,note_id,suppressed) VALUES (?,?,?,0) " +
          "ON CONFLICT(key) DO UPDATE SET expires=excluded.expires,note_id=excluded.note_id,suppressed=0",
        ).run(key, now + (stamped.cooldownSec ?? 60) * 1000, Number(lastInsertRowid));
      }
    }).immediate();
    return { queued: true, channels };
  }

  observe(event: BusEvent) {
    const note = buildEventNotice(event);
    if (note) this.enqueue(note);
  }

  nextDue(channel: ImChannel, now = Date.now()): OutboxRow | null {
    return this.db.query<OutboxRow, [string, number]>(
      "SELECT id,channel,priority,note_json,count,attempts,due FROM notify_outbox " +
      "WHERE channel=? AND sent IS NULL AND due<=? ORDER BY priority ASC, due ASC, id ASC LIMIT 1",
    ).get(channel, now);
  }

  async dispatchOne(channel: ImChannel, now = Date.now()): Promise<boolean> {
    const row = this.nextDue(channel, now);
    if (!row) return false;
    const note = { ...(JSON.parse(row.note_json) as Notice), count: row.count };
    try {
      if (channel === "telegram") {
        if (this.customSenders?.telegram) await this.customSenders.telegram(note);
        else if (this.im.telegram) await sendTelegram(this.im.telegram, note);
      } else if (channel === "feishu") {
        if (this.customSenders?.feishu) await this.customSenders.feishu(note);
        else if (this.feishu) await this.feishu.send(note);
      }
      this.db.query("UPDATE notify_outbox SET sent=?,failure=NULL WHERE id=?").run(Date.now(), row.id);
    } catch (error) {
      const backoff = Math.min(300, 2 ** Math.min(row.attempts + 1, 9)) * 1000;
      const msg = (error as Error).message;
      console.warn("Notifier delivery delayed", channel, msg);
      this.db.query("UPDATE notify_outbox SET attempts=attempts+1,due=?,failure=? WHERE id=?")
        .run(Date.now() + backoff, msg, row.id);
    }
    return true;
  }

  async run(signal: AbortSignal) {
    const loop = async (channel: ImChannel) => {
      while (!signal.aborted) {
        const didWork = await this.dispatchOne(channel);
        if (!didWork) await Bun.sleep(250);
      }
    };
    await Promise.all((["telegram", "feishu"] as const).map(loop));
  }

  health() {
    const pending = this.db.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM notify_outbox WHERE sent IS NULL").get()!.n;
    const failures = this.db.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM notify_outbox WHERE sent IS NULL AND failure IS NOT NULL").get()!.n;
    return { channels: this.channels, pending, failures };
  }
}
