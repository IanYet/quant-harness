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
  return strVal(t.strategyId) ?? strVal(t.planName) ?? strVal(t.draftPath) ?? strVal(t.entryPath) ?? strVal(t.planPath);
}

function formatDuration(startedAt?: number, endedAt?: number): string | undefined {
  if (startedAt === undefined || endedAt === undefined || endedAt < startedAt) return undefined;
  const totalSec = Math.max(0, Math.round((endedAt - startedAt) / 1000));
  if (totalSec < 60) return `${totalSec} 秒`;
  const days = Math.floor(totalSec / 86_400);
  const hours = Math.floor((totalSec % 86_400) / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  const parts: string[] = [];
  if (days > 0) parts.push(`${days} 天`);
  if (hours > 0) parts.push(`${hours} 小时`);
  if (mins > 0) parts.push(`${mins} 分`);
  if (days === 0 && hours === 0 && secs > 0) parts.push(`${secs} 秒`);
  return parts.join(" ");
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
      detailLines.push(`• 挂单 ${sym} ${orderTypeLabel(o.orderType ?? o.type)} ${side} ${qty}${px ? " @ " + fmtNum(px) : ""}`.trim());
    }
    if (openOrders.length > 6) detailLines.push(`• …另余 ${openOrders.length - 6} 笔挂单`);
  }
  return { summary, fields, detail: detailLines.length ? detailLines.join("\n") : undefined };
}

type FillAggregate = {
  count: number;
  totalQty: number;
  totalNotional: number;
  avgPrice: number;
  totalRpnl: number;
  feeText: string;
  latestTs: number;
  tradeIds: string[];
};

function aggregateFills(fills: BusEvent[]): FillAggregate {
  const ordered = [...fills].sort((a, b) => (a.seq - b.seq) || (a.ts - b.ts));
  let totalQty = 0;
  let totalNotional = 0;
  let totalRpnl = 0;
  let latestTs = 0;
  const feesByAsset = new Map<string, number>();
  const tradeIds: string[] = [];

  for (const event of ordered) {
    const p = event.payload;
    const qty = numVal(p.qty) ?? 0;
    const price = numVal(p.price) ?? 0;
    const rpnl = numVal(p.realizedPnl) ?? 0;
    const fee = numVal(p.fee) ?? 0;
    const feeAsset = strVal(p.feeAsset) ?? "USDT";
    totalQty += qty;
    if (qty > 0 && price > 0) totalNotional += qty * price;
    totalRpnl += rpnl;
    if (fee > 0) feesByAsset.set(feeAsset, (feesByAsset.get(feeAsset) ?? 0) + fee);
    if (event.ts > latestTs) latestTs = event.ts;
    const tid = strVal(p.tradeId);
    if (tid) tradeIds.push(tid);
  }

  const avgPrice = totalQty > 0 && totalNotional > 0 ? totalNotional / totalQty : 0;
  const feeText = [...feesByAsset.entries()]
    .filter(([, amount]) => amount > 0)
    .map(([asset, amount]) => `${fmtNum(amount, 4)} ${asset}`)
    .join(" + ");

  return {
    count: ordered.length,
    totalQty,
    totalNotional,
    avgPrice,
    totalRpnl,
    feeText,
    latestTs,
    tradeIds,
  };
}

function buildSingleFillNotice(event: BusEvent): Notice {
  const p = event.payload;
  const isShadow = event.topic.startsWith("shadow.");
  const mode = strVal(p.mode) ?? (isShadow ? "shadow" : "live");
  const accountId = strVal(p.accountId);
  const symbol = strVal(p.symbol);
  const dedupKey = event.topic + ":" + [
    p.accountId, p.runId, p.symbol, p.code, p.tradeId, p.algoId, p.status, p.enabled, p.scope, p.title,
  ].join(":");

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
  if (rpnl !== undefined && Math.abs(rpnl) >= 1e-8) {
    fields.push({ label: "已实现盈亏", value: `${fmtSignedUsd(rpnl)} USDT` });
  }
  if (fee !== undefined && fee > 0) {
    fields.push({ label: "手续费", value: `${fmtNum(fee, 4)} ${feeAsset}` });
  }
  fields.push({ label: "来源", value: sourceLabel(p.source, strVal(p.strategyId), strVal(p.runId)) });
  if (strVal(p.tradeId)) fields.push({ label: "成交号", value: strVal(p.tradeId)! });
  if (strVal(p.exchangeOrderId)) fields.push({ label: "订单号", value: strVal(p.exchangeOrderId)! });

  const tone: NoticeTone = rpnl !== undefined && rpnl > 1e-8 ? "green" : "blue";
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

export function buildOrderFillsNotice(fills: BusEvent[], orderEvent?: BusEvent): Notice | null {
  if (!fills.length) return null;
  if (fills.length === 1) return buildSingleFillNotice(fills[0]);

  const agg = aggregateFills(fills);
  const first = fills[0];
  const p = first.payload;
  const ord = orderEvent?.payload;
  const isShadow = first.topic.startsWith("shadow.");
  const mode = strVal(p.mode) ?? (isShadow ? "shadow" : "live");
  const accountId = strVal(p.accountId);
  const symbol = strVal(p.symbol);
  const action = sideLabel(p.side ?? ord?.side, p.positionSide ?? ord?.positionSide);
  const avgPrice = agg.avgPrice > 0 ? agg.avgPrice : (numVal(ord?.avgPrice) ?? 0);
  const summaryParts = [action, fmtNum(agg.totalQty)];
  if (avgPrice > 0) summaryParts.push(`@ ${fmtNum(avgPrice)}`);

  const fields: NoticeField[] = [
    { label: "成交数量", value: `${fmtNum(agg.totalQty)}（${agg.count} 笔）` },
  ];
  if (avgPrice > 0) fields.push({ label: "成交均价", value: fmtNum(avgPrice) });
  if (agg.totalNotional > 0) fields.push({ label: "成交额", value: `${fmtUsd(agg.totalNotional)} USDT` });
  if (Math.abs(agg.totalRpnl) >= 1e-8) {
    fields.push({ label: "已实现盈亏", value: `${fmtSignedUsd(agg.totalRpnl)} USDT` });
  }
  if (agg.feeText) fields.push({ label: "手续费", value: agg.feeText });
  fields.push({ label: "来源", value: sourceLabel(p.source, strVal(p.strategyId), strVal(p.runId)) });
  const orderId = strVal(p.exchangeOrderId) ?? strVal(ord?.exchangeOrderId);
  if (orderId) fields.push({ label: "订单号", value: orderId });

  const dedupKey = `${first.topic}:${[accountId ?? "", strVal(p.runId) ?? "", symbol ?? "", "order", orderId ?? "", agg.tradeIds.join(",")].join(":")}`;
  return makeNotice({
    level: "info",
    tone: agg.totalRpnl > 1e-8 ? "green" : "blue",
    title: `${isShadow ? "模拟成交" : "成交通知"}${symbol ? " · " + symbol : ""}`,
    subtitle: buildSubtitle(mode, accountId),
    summary: summaryParts.join(" "),
    fields,
    ts: agg.latestTs || first.ts,
    dedupKey,
  });
}

export function buildAlgoCompletedNotice(algoEvent: BusEvent, fills: BusEvent[] = [], orderEvent?: BusEvent): Notice {
  const p = algoEvent.payload;
  const ord = orderEvent?.payload;
  const firstFill = fills[0]?.payload;
  const isShadow = algoEvent.topic.startsWith("shadow.");
  const mode = strVal(p.mode) ?? (isShadow ? "shadow" : "live");
  const accountId = strVal(p.accountId);
  const symbol = strVal(p.symbol);
  const typeCn = orderTypeLabel(p.orderType ?? p.type);
  const action = sideLabel(p.side ?? firstFill?.side ?? ord?.side, p.positionSide ?? firstFill?.positionSide ?? ord?.positionSide);
  const triggerPrice = numVal(p.triggerPrice);
  const limitPrice = numVal(p.price);
  const qty = numVal(p.qty);
  const closePos = p.closePosition === true;
  const source = p.source && p.source !== "external" ? p.source : (firstFill?.source ?? ord?.source ?? p.source);
  const strategyId = strVal(p.strategyId) ?? strVal(firstFill?.strategyId) ?? strVal(ord?.strategyId);
  const runId = strVal(p.runId) ?? strVal(firstFill?.runId) ?? strVal(ord?.runId);
  const algoId = strVal(p.algoId);
  const actualOrderId = strVal(p.actualOrderId) ?? strVal(ord?.exchangeOrderId) ?? strVal(firstFill?.exchangeOrderId);
  const dedupKey = algoEvent.topic + ":" + [
    p.accountId, p.runId, p.symbol, p.code, p.tradeId, p.algoId, "FINISHED", p.enabled, p.scope, p.title,
  ].join(":");

  const fields: NoticeField[] = [];
  let summary: string;
  let ts = algoEvent.ts;

  if (fills.length > 0) {
    const agg = aggregateFills(fills);
    const avgPrice = agg.avgPrice > 0 ? agg.avgPrice : (numVal(ord?.avgPrice) ?? numVal(p.avgPrice) ?? 0);
    const totalNotional = agg.totalNotional > 0 ? agg.totalNotional : (avgPrice > 0 ? agg.totalQty * avgPrice : 0);
    summary = `${typeCn} · ${action} ${fmtNum(agg.totalQty)}${avgPrice > 0 ? " @ " + fmtNum(avgPrice) : ""}`;
    fields.push({
      label: "成交数量",
      value: agg.count > 1 ? `${fmtNum(agg.totalQty)}（${agg.count} 笔）` : fmtNum(agg.totalQty),
    });
    if (avgPrice > 0) fields.push({ label: "成交均价", value: fmtNum(avgPrice) });
    if (totalNotional > 0) fields.push({ label: "成交额", value: `${fmtUsd(totalNotional)} USDT` });
    if (Math.abs(agg.totalRpnl) >= 1e-8) {
      fields.push({ label: "已实现盈亏", value: `${fmtSignedUsd(agg.totalRpnl)} USDT` });
    }
    if (agg.feeText) fields.push({ label: "手续费", value: agg.feeText });
    if (triggerPrice !== undefined && triggerPrice > 0) fields.push({ label: "触发价", value: fmtNum(triggerPrice) });
    ts = Math.max(algoEvent.ts, agg.latestTs);
  } else if (ord && (numVal(ord.filledQty) ?? 0) > 0) {
    const filledQty = numVal(ord.filledQty)!;
    const avgPrice = numVal(ord.avgPrice) ?? numVal(p.avgPrice) ?? 0;
    summary = `${typeCn} · ${action} ${fmtNum(filledQty)}${avgPrice > 0 ? " @ " + fmtNum(avgPrice) : ""}`;
    fields.push({ label: "成交数量", value: fmtNum(filledQty) });
    if (avgPrice > 0) fields.push({ label: "成交均价", value: fmtNum(avgPrice) });
    if (avgPrice > 0) fields.push({ label: "成交额", value: `${fmtUsd(filledQty * avgPrice)} USDT` });
    if (triggerPrice !== undefined && triggerPrice > 0) fields.push({ label: "触发价", value: fmtNum(triggerPrice) });
  } else {
    const ordStatus = String(ord?.status ?? "").toUpperCase();
    const statusText = ordStatus === "NEW" ? "已完成（挂单中）" : "已完成";
    const summaryParts = [typeCn, action];
    if (closePos) summaryParts.push("全部平仓");
    else if (qty !== undefined && qty > 0) summaryParts.push(fmtNum(qty));
    if (triggerPrice !== undefined && triggerPrice > 0) summaryParts.push(`触发价 ${fmtNum(triggerPrice)}`);
    summary = summaryParts.join(" · ");
    fields.push({ label: "状态", value: statusText });
    fields.push({ label: "数量", value: closePos ? "全部平仓" : (qty !== undefined && qty > 0 ? fmtNum(qty) : "—") });
    if (triggerPrice !== undefined && triggerPrice > 0) fields.push({ label: "触发价", value: fmtNum(triggerPrice) });
    if (limitPrice !== undefined && limitPrice > 0) fields.push({ label: "委托价", value: fmtNum(limitPrice) });
  }

  fields.push({ label: "来源", value: sourceLabel(source, strategyId, runId) });
  if (algoId) fields.push({ label: "条件单号", value: algoId });
  if (actualOrderId) fields.push({ label: "订单号", value: actualOrderId });

  return makeNotice({
    level: "info",
    tone: "green",
    title: `${isShadow ? "模拟条件单" : "条件单"}已完成${symbol ? " · " + symbol : ""}`,
    subtitle: buildSubtitle(mode, accountId),
    summary,
    fields,
    ts,
    dedupKey,
  });
}

export function buildEventNotice(event: BusEvent, now = Date.now()): Notice | null {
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
  if ((event.topic.endsWith(".fill") || event.topic.endsWith(".algo_order")) && now - event.ts > 5 * 60_000) return null;
  if (event.topic.endsWith(".algo_order") && !["TRIGGERING", "FINISHED", "REJECTED"].includes(String(p.status))) return null;
  if (event.topic === "sys.run_lifecycle" && !["active", "stopped", "completed", "failed", "interrupted"].includes(String(p.status))) return null;
  if (event.topic === "sys.run_lifecycle" && p.status === "completed" && p.notifyOnComplete === false) return null;

  const dedupKey = event.topic + ":" + [
    p.accountId, p.runId, p.symbol, p.code, p.tradeId, p.algoId, p.status, p.enabled, p.scope, p.title,
  ].join(":");

  const isShadow = event.topic.startsWith("shadow.");
  const mode = strVal(p.mode) ?? (isShadow ? "shadow" : "live");
  const accountId = strVal(p.accountId);
  const symbol = strVal(p.symbol);

  // 1. 成交回报
  if (event.topic === "trade.fill" || event.topic === "shadow.fill") {
    return buildSingleFillNotice(event);
  }

  // 2. 条件单 / Algo 单关键状态（压缩为：触发中 / 已完成 / 已拒绝，过滤中间态 TRIGGERED）
  if (event.topic === "trade.algo_order" || event.topic === "shadow.algo_order") {
    const status = String(p.status ?? "").toUpperCase();
    if (status === "FINISHED") return buildAlgoCompletedNotice(event);
    const statusCn = algoStatusLabel(status);
    const typeCn = orderTypeLabel(p.orderType ?? p.type);
    const action = sideLabel(p.side, p.positionSide);
    const triggerPrice = numVal(p.triggerPrice);
    const price = numVal(p.price);
    const qty = numVal(p.qty);
    const closePos = p.closePosition === true;
    const summaryParts = [typeCn, action];
    if (closePos) summaryParts.push("全部平仓");
    else if (qty !== undefined && qty > 0) summaryParts.push(fmtNum(qty));
    if (triggerPrice !== undefined && triggerPrice > 0) summaryParts.push(`触发价 ${fmtNum(triggerPrice)}`);

    const fields: NoticeField[] = [
      { label: "状态", value: statusCn },
      { label: "数量", value: closePos ? "全部平仓" : (qty !== undefined && qty > 0 ? fmtNum(qty) : "—") },
    ];
    if (triggerPrice !== undefined && triggerPrice > 0) fields.push({ label: "触发价", value: fmtNum(triggerPrice) });
    if (price !== undefined && price > 0) fields.push({ label: "委托价", value: fmtNum(price) });
    fields.push({ label: "来源", value: sourceLabel(p.source, strVal(p.strategyId), strVal(p.runId)) });
    if (strVal(p.algoId)) fields.push({ label: "条件单号", value: strVal(p.algoId)! });

    return makeNotice({
      level: status === "REJECTED" ? "warn" : "info",
      tone: status === "REJECTED" ? "orange" : "blue",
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

  // 5. 托管脚本生命周期（上线 / 下线 / 完工 / 异常终止 / 中断）
  if (event.topic === "sys.run_lifecycle") {
    const status = String(p.status ?? "");
    const kindCn = runKindLabel(p.runKind);
    const target = targetLabel(p.target);
    const runId = strVal(p.runId);
    const transition = strVal(p.transition);
    const restartCount = numVal(p.restartCount);
    const actor = strVal(p.actor);
    const reason = strVal(p.reason);
    const duration = formatDuration(numVal(p.startedAt), numVal(p.endedAt));
    const lifecycleDedupKey = [
      event.topic,
      accountId ?? "",
      runId ?? "",
      status,
      transition ?? "",
      status === "active" && restartCount ? String(restartCount) : "",
      status === "completed" ? (strVal(p.title) ?? "") : "",
    ].join(":");

    const fields: NoticeField[] = [
      { label: "类型", value: kindCn },
    ];
    if (target) fields.push({ label: "目标", value: target });
    if (runId) fields.push({ label: "运行 ID", value: runId });

    if (status === "active") {
      const isRecovered = transition === "recovered";
      const isRestarted = transition === "restarted" || (!isRecovered && (restartCount ?? 0) > 0);
      const replacedTarget = strVal(p.replacedTarget);
      const isReplaced = transition === "replaced" || Boolean(replacedTarget);
      if (replacedTarget) fields.push({ label: "替换自", value: replacedTarget });
      if (mode === "shadow" && strVal(p.marketSource)) {
        fields.push({ label: "行情源", value: p.marketSource === "testnet" ? "测试网 (Demo)" : "主网" });
      }
      if (restartCount !== undefined && restartCount > 0) {
        fields.push({ label: "重启次数", value: `${restartCount} 次` });
      }
      if (actor) fields.push({ label: "操作人", value: actor });
      if (reason) fields.push({ label: "备注", value: reason, inline: false });

      const name = target ?? runId ?? kindCn;
      const title = isRecovered || isRestarted ? `${kindCn}已恢复运行` : `${kindCn}已上线`;
      const summary = isRecovered
        ? `${name} 在服务重启后已恢复运行`
        : isRestarted
          ? `${name} 崩溃后已重启并恢复运行（第 ${restartCount ?? 1} 次重启）`
          : isReplaced
            ? `${name} 已换版上线（替换 ${replacedTarget ?? "旧运行"}）`
            : `${name} 已上线并开始运行`;

      return makeNotice({
        level: "info",
        tone: "green",
        title,
        subtitle: buildSubtitle(mode, accountId),
        summary,
        fields,
        ts: event.ts,
        dedupKey: lifecycleDedupKey,
      });
    }

    if (status === "stopped") {
      const replacedByTarget = strVal(p.replacedByTarget);
      const isReplaced = transition === "replaced" || Boolean(replacedByTarget);
      const handoverOrders = strVal(p.handoverOrders);
      if (replacedByTarget) fields.push({ label: "替换为", value: replacedByTarget });
      if (isReplaced && handoverOrders) {
        fields.push({ label: "交接策略", value: handoverOrders === "adopt" ? "接管现有挂单" : "撤销旧挂单" });
      }
      if (duration) fields.push({ label: "运行时长", value: duration });
      if (actor) fields.push({ label: "操作人", value: actor });
      if (reason) fields.push({ label: "备注", value: reason, inline: false });

      const name = target ?? runId ?? kindCn;
      const summary = isReplaced
        ? `${name} 已被 ${replacedByTarget ?? "新运行"} 替换下线`
        : `${name} 已停止运行并下线${accountId ? "，账户锁已释放" : ""}`;

      return makeNotice({
        level: "info",
        tone: "blue",
        title: `${kindCn}已下线`,
        subtitle: buildSubtitle(mode, accountId),
        summary,
        fields,
        ts: event.ts,
        dedupKey: lifecycleDedupKey,
      });
    }

    if (status === "completed") {
      const level = (p.level as Notice["level"]) ?? "info";
      const rawTitle = strVal(p.title);
      const title = !rawTitle || /^Run completed \(/.test(rawTitle) ? `${kindCn}已完成` : rawTitle;
      const comp = rec(p.completionSummary);
      const summary = strVal(comp?.reason) ?? strVal(comp?.note) ?? `${kindCn}已按预期完工退场${accountId ? "，账户锁已释放" : ""}`;
      if (duration) fields.push({ label: "运行时长", value: duration });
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
        dedupKey: lifecycleDedupKey,
      });
    }

    const isFailed = status === "failed";
    if (duration) fields.push({ label: "运行时长", value: duration });
    if (restartCount !== undefined && restartCount > 0) {
      fields.push({ label: "重启次数", value: `${restartCount} 次` });
    }
    if (actor) fields.push({ label: "操作人", value: actor });
    if (reason) fields.push({ label: "备注", value: reason, inline: false });
    return makeNotice({
      level: isFailed ? "critical" : "info",
      tone: isFailed ? "red" : "orange",
      title: isFailed ? `${kindCn}异常终止` : `${kindCn}已中断`,
      subtitle: buildSubtitle(mode, accountId),
      summary: isFailed ? `${target ?? runId ?? kindCn} 运行失败，请检查日志` : `${target ?? runId ?? kindCn} 已被中断停止`,
      fields,
      ts: event.ts,
      dedupKey: lifecycleDedupKey,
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
      const typeCn = orderTypeLabel(order.type ?? order.orderType);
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

const ALGO_FILL_WAIT_MS = 1500;
const FILL_HOLD_MS = 500;
const TRIGGERING_FILL_HOLD_MS = 1500;
const TRIGGERING_TTL_MS = 15_000;
const RECENT_ORDER_TTL_MS = 60_000;
const REPORTED_TRADE_TTL_MS = 5 * 60_000;
const TERMINAL_ORDER_STATUSES = new Set(["FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"]);

type PendingAlgo = {
  key: string;
  scopeKey: string;
  mode: string;
  accountId: string;
  symbol: string;
  algoId: string;
  clientAlgoId?: string;
  actualOrderId?: string;
  triggeringSent: boolean;
  finishedEvent?: BusEvent;
  orderEvent?: BusEvent;
  fills: Map<string, BusEvent>;
  createdAt: number;
  flushAt?: number;
  expiresAt: number;
};

type PendingOrder = {
  key: string;
  scopeKey: string;
  mode: string;
  accountId: string;
  symbol: string;
  exchangeOrderId: string;
  orderEvent?: BusEvent;
  fills: Map<string, BusEvent>;
  firstSeenAt: number;
  flushAt: number;
};

function eventScopeParts(event: BusEvent) {
  const p = event.payload;
  const isShadow = event.topic.startsWith("shadow.");
  const mode = strVal(p.mode) ?? (isShadow ? "shadow" : "live");
  const accountId = strVal(p.accountId) ?? "";
  const symbol = strVal(p.symbol) ?? "";
  return { mode, accountId, symbol, scopeKey: `${mode}:${accountId}:${symbol}` };
}

export class CoreNotifier {
  private feishu?: FeishuSender;
  private im: ImSettings;
  private channels: ImChannel[];
  private readonly customSenders?: SenderHooks;
  private readonly pendingAlgos = new Map<string, PendingAlgo>();
  private readonly orderToAlgo = new Map<string, string>();
  private readonly clientAlgoToAlgo = new Map<string, string>();
  private readonly pendingOrders = new Map<string, PendingOrder>();
  private readonly recentOrders = new Map<string, { event: BusEvent; at: number }>();
  private readonly reportedTrades = new Map<string, number>();
  private readonly reportedAlgos = new Map<string, number>();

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

  private hasActiveTriggeringAlgo(scopeKey: string, now: number): boolean {
    for (const algo of this.pendingAlgos.values()) {
      if (algo.scopeKey === scopeKey && !algo.finishedEvent && now < algo.expiresAt) return true;
    }
    return false;
  }

  private bindAlgoOrder(algo: PendingAlgo, orderId: string) {
    algo.actualOrderId = orderId;
    const orderKey = `${algo.scopeKey}:${orderId}`;
    this.orderToAlgo.set(orderKey, algo.key);
    const cached = this.recentOrders.get(orderKey);
    if (cached && (!algo.orderEvent || cached.event.seq >= algo.orderEvent.seq)) {
      algo.orderEvent = cached.event;
    }
    const pending = this.pendingOrders.get(orderKey);
    if (pending) {
      if (pending.orderEvent && (!algo.orderEvent || pending.orderEvent.seq >= algo.orderEvent.seq)) {
        algo.orderEvent = pending.orderEvent;
      }
      for (const [tradeId, fill] of pending.fills) algo.fills.set(tradeId, fill);
      this.pendingOrders.delete(orderKey);
    }
  }

  private findPendingAlgo(scopeKey: string, orderId?: string, clientId?: string): PendingAlgo | undefined {
    const algoKey = (orderId ? this.orderToAlgo.get(`${scopeKey}:${orderId}`) : undefined)
      ?? (clientId ? this.clientAlgoToAlgo.get(`${scopeKey}:${clientId}`) : undefined);
    return algoKey ? this.pendingAlgos.get(algoKey) : undefined;
  }

  private isAlgoReadyToFlush(algo: PendingAlgo): boolean {
    if (!algo.finishedEvent) return false;
    if (!algo.actualOrderId) return true;
    if (!algo.orderEvent) return false;
    const ordStatus = String(algo.orderEvent.payload.status ?? "").toUpperCase();
    if (!TERMINAL_ORDER_STATUSES.has(ordStatus)) return false;
    const expectedQty = numVal(algo.orderEvent.payload.filledQty) ?? 0;
    if (expectedQty <= 0) return true;
    let fillQty = 0;
    for (const fill of algo.fills.values()) fillQty += numVal(fill.payload.qty) ?? 0;
    return fillQty >= expectedQty - 1e-8;
  }

  private cleanupAlgo(algo: PendingAlgo) {
    this.pendingAlgos.delete(algo.key);
    if (algo.actualOrderId) {
      const orderKey = `${algo.scopeKey}:${algo.actualOrderId}`;
      if (this.orderToAlgo.get(orderKey) === algo.key) this.orderToAlgo.delete(orderKey);
    }
    if (algo.clientAlgoId) {
      const clientKey = `${algo.scopeKey}:${algo.clientAlgoId}`;
      if (this.clientAlgoToAlgo.get(clientKey) === algo.key) this.clientAlgoToAlgo.delete(clientKey);
    }
  }

  private markTradesReported(scopeKey: string, fills: Iterable<BusEvent>, now: number) {
    const expires = now + REPORTED_TRADE_TTL_MS;
    for (const fill of fills) {
      const tradeId = strVal(fill.payload.tradeId);
      if (tradeId) this.reportedTrades.set(`${scopeKey}:${tradeId}`, expires);
    }
  }

  private flushAlgo(algo: PendingAlgo, now: number) {
    const fills = [...algo.fills.values()];
    if (algo.finishedEvent) {
      const notice = buildAlgoCompletedNotice(algo.finishedEvent, fills, algo.orderEvent);
      this.enqueue(notice, now);
      this.markTradesReported(algo.scopeKey, fills, now);
      this.reportedAlgos.set(algo.key, now + REPORTED_TRADE_TTL_MS);
    } else if (fills.length > 0) {
      const notice = buildOrderFillsNotice(fills, algo.orderEvent);
      if (notice) {
        this.enqueue(notice, now);
        this.markTradesReported(algo.scopeKey, fills, now);
      }
    }
    this.cleanupAlgo(algo);
  }

  private flushOrder(pending: PendingOrder, now: number) {
    this.pendingOrders.delete(pending.key);
    const fresh: BusEvent[] = [];
    for (const [tradeId, fill] of pending.fills) {
      const reportedUntil = this.reportedTrades.get(`${pending.scopeKey}:${tradeId}`);
      if (reportedUntil !== undefined && reportedUntil > now) continue;
      fresh.push(fill);
    }
    if (!fresh.length) return;
    const notice = buildOrderFillsNotice(fresh, pending.orderEvent);
    if (notice) {
      this.enqueue(notice, now);
      this.markTradesReported(pending.scopeKey, fresh, now);
    }
  }

  flushPending(now = Date.now(), forceAll = false) {
    const enqueueNow = forceAll ? Date.now() : now;
    for (const algo of [...this.pendingAlgos.values()]) {
      if (algo.finishedEvent && (forceAll || now >= (algo.flushAt ?? 0) || this.isAlgoReadyToFlush(algo))) {
        this.flushAlgo(algo, enqueueNow);
      } else if (!algo.finishedEvent && (forceAll || now >= algo.expiresAt)) {
        this.flushAlgo(algo, enqueueNow);
      }
    }
    for (const pending of [...this.pendingOrders.values()]) {
      if (forceAll || now >= pending.flushAt) {
        this.flushOrder(pending, enqueueNow);
      }
    }
    if (!forceAll) {
      for (const [key, entry] of this.recentOrders) {
        if (now - entry.at > RECENT_ORDER_TTL_MS) this.recentOrders.delete(key);
      }
      for (const [key, expires] of this.reportedTrades) {
        if (now >= expires) this.reportedTrades.delete(key);
      }
      for (const [key, expires] of this.reportedAlgos) {
        if (now >= expires) this.reportedAlgos.delete(key);
      }
    }
  }

  observe(event: BusEvent, now = Date.now()) {
    const p = event.payload;
    if (event.topic === "trade.order" || event.topic === "shadow.order") {
      if (p.historical === true || now - event.ts > 5 * 60_000) return;
      const { scopeKey } = eventScopeParts(event);
      const orderId = strVal(p.exchangeOrderId);
      if (!orderId) return;
      const orderKey = `${scopeKey}:${orderId}`;
      this.recentOrders.set(orderKey, { event, at: now });
      const clientId = strVal(p.exchangeClientId);
      const algo = this.findPendingAlgo(scopeKey, orderId, clientId);
      if (algo) {
        this.bindAlgoOrder(algo, orderId);
        algo.orderEvent = event;
        if (this.isAlgoReadyToFlush(algo)) this.flushAlgo(algo, now);
        return;
      }
      const pending = this.pendingOrders.get(orderKey);
      if (pending) pending.orderEvent = event;
      return;
    }

    if (event.topic === "trade.algo_order" || event.topic === "shadow.algo_order") {
      if (p.historical === true || now - event.ts > 5 * 60_000) return;
      const status = String(p.status ?? "").toUpperCase();
      const algoId = strVal(p.algoId);
      if (!algoId) {
        const note = buildEventNotice(event, now);
        if (note) this.enqueue(note, now);
        return;
      }
      const { mode, accountId, symbol, scopeKey } = eventScopeParts(event);
      const algoKey = `${scopeKey}:${algoId}`;
      const actualOrderId = strVal(p.actualOrderId);
      const clientAlgoId = strVal(p.clientAlgoId) ?? strVal(p.exchangeClientId);

      if (status === "REJECTED") {
        const existing = this.pendingAlgos.get(algoKey);
        if (existing) this.flushAlgo(existing, now);
        const note = buildEventNotice(event, now);
        if (note) this.enqueue(note, now);
        return;
      }
      if (status === "CANCELED" || status === "EXPIRED" || status === "EXPIRED_IN_MATCH") {
        const existing = this.pendingAlgos.get(algoKey);
        if (existing) this.flushAlgo(existing, now);
        return;
      }
      if (status !== "TRIGGERING" && status !== "TRIGGERED" && status !== "FINISHED") return;
      const reportedAlgoUntil = this.reportedAlgos.get(algoKey);
      if (reportedAlgoUntil !== undefined && reportedAlgoUntil > now) return;

      let algo = this.pendingAlgos.get(algoKey);
      if (!algo) {
        algo = {
          key: algoKey,
          scopeKey,
          mode,
          accountId,
          symbol,
          algoId,
          clientAlgoId,
          actualOrderId,
          triggeringSent: false,
          fills: new Map(),
          createdAt: now,
          expiresAt: now + TRIGGERING_TTL_MS,
        };
        this.pendingAlgos.set(algoKey, algo);
      }
      if (clientAlgoId) {
        algo.clientAlgoId = clientAlgoId;
        this.clientAlgoToAlgo.set(`${scopeKey}:${clientAlgoId}`, algo.key);
      }
      if (actualOrderId) this.bindAlgoOrder(algo, actualOrderId);

      if (status === "TRIGGERING") {
        // Extend any very recent same-symbol buffered order fills in case ORDER_TRADE_UPDATE arrived slightly before TRIGGERING.
        for (const pending of this.pendingOrders.values()) {
          if (pending.scopeKey === scopeKey) {
            pending.flushAt = Math.max(pending.flushAt, now + TRIGGERING_FILL_HOLD_MS);
          }
        }
        if (!algo.triggeringSent) {
          algo.triggeringSent = true;
          const note = buildEventNotice(event, now);
          if (note) this.enqueue(note, now);
        }
        return;
      }

      if (status === "TRIGGERED") {
        // Intermediate exchange status: suppress standalone notification and keep binding actualOrderId.
        return;
      }

      // status === "FINISHED"
      algo.finishedEvent = event;
      if (this.isAlgoReadyToFlush(algo)) {
        this.flushAlgo(algo, now);
      } else {
        algo.flushAt = now + ALGO_FILL_WAIT_MS;
      }
      return;
    }

    if (event.topic === "trade.fill" || event.topic === "shadow.fill") {
      if (p.historical === true || now - event.ts > 5 * 60_000) return;
      const { mode, accountId, symbol, scopeKey } = eventScopeParts(event);
      const tradeId = strVal(p.tradeId);
      if (tradeId) {
        const reportedUntil = this.reportedTrades.get(`${scopeKey}:${tradeId}`);
        if (reportedUntil !== undefined && reportedUntil > now) return;
      }
      const orderId = strVal(p.exchangeOrderId);
      if (!orderId) {
        const note = buildEventNotice(event, now);
        if (note) this.enqueue(note, now);
        return;
      }

      const clientId = strVal(p.exchangeClientId);
      const algo = this.findPendingAlgo(scopeKey, orderId, clientId);
      if (algo) {
        this.bindAlgoOrder(algo, orderId);
        algo.fills.set(tradeId ?? `seq:${event.seq}`, event);
        if (this.isAlgoReadyToFlush(algo)) this.flushAlgo(algo, now);
        return;
      }

      const orderKey = `${scopeKey}:${orderId}`;
      let pending = this.pendingOrders.get(orderKey);
      const holdMs = this.hasActiveTriggeringAlgo(scopeKey, now) ? TRIGGERING_FILL_HOLD_MS : FILL_HOLD_MS;
      if (!pending) {
        pending = {
          key: orderKey,
          scopeKey,
          mode,
          accountId,
          symbol,
          exchangeOrderId: orderId,
          orderEvent: this.recentOrders.get(orderKey)?.event,
          fills: new Map(),
          firstSeenAt: now,
          flushAt: now + holdMs,
        };
        this.pendingOrders.set(orderKey, pending);
      } else {
        if (!pending.orderEvent) pending.orderEvent = this.recentOrders.get(orderKey)?.event;
        pending.flushAt = Math.min(pending.firstSeenAt + TRIGGERING_FILL_HOLD_MS, Math.max(pending.flushAt, now + holdMs));
      }
      pending.fills.set(tradeId ?? `seq:${event.seq}`, event);
      return;
    }

    const note = buildEventNotice(event, now);
    if (note) this.enqueue(note, now);
  }

  nextDue(channel: ImChannel, now = Date.now()): OutboxRow | null {
    return this.db.query<OutboxRow, [string, number]>(
      "SELECT id,channel,priority,note_json,count,attempts,due FROM notify_outbox " +
      "WHERE channel=? AND sent IS NULL AND due<=? ORDER BY priority ASC, due ASC, id ASC LIMIT 1",
    ).get(channel, now);
  }

  async dispatchOne(channel: ImChannel, now = Date.now()): Promise<boolean> {
    this.flushPending(now);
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
    this.flushPending(Date.now(), true);
  }

  health() {
    const pending = this.db.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM notify_outbox WHERE sent IS NULL").get()!.n;
    const failures = this.db.query<{ n: number }, []>("SELECT COUNT(*) AS n FROM notify_outbox WHERE sent IS NULL AND failure IS NOT NULL").get()!.n;
    return { channels: this.channels, pending, failures };
  }
}
