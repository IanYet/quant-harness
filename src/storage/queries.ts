import type { SQLQueryBindings } from "bun:sqlite";
import type { FundingRate, Kline, KlineInterval } from "@quant/tools";
import { AGGREGATES, aggregateMinuteBars, type AggregateInterval } from "../shared/bars";
import { bad, queryNumber, oneOf, str, SYMBOL } from "../shared/http";
import type { Storage } from "./db";

export function range(url: URL, now = Date.now()) {
  const start = queryNumber(url, "start", 0);
  const end = queryNumber(url, "end", now);
  if (start > end) bad("start must be <= end");
  return { start, end };
}

export function symbol(url: URL, fallback: string) {
  return str(url.searchParams.get("symbol") ?? fallback, "symbol", SYMBOL);
}

/**
 * Reads closed klines for the requested interval. For higher timeframes (5m/15m/1h/4h/1d),
 * fills any missing buckets by aggregating stored 1m bars so gaps in native aggregation never drop bars.
 */
export function readKlines(storage: Storage, ticker: string, interval: KlineInterval, start: number, end: number, limit = 100_000): Kline[] {
  const direct = storage.timeseries.query<Kline, [string, string, number, number, number]>(
    "SELECT symbol,interval,open_time AS openTime,close_time AS closeTime,open AS o,high AS h,low AS l,close AS c," +
    "volume AS v,quote_volume AS quoteVolume,1 AS closed FROM klines WHERE symbol=? AND interval=? AND open_time>=? " +
    "AND close_time<=? ORDER BY open_time LIMIT ?",
  ).all(ticker, interval, start, end, limit).map(row => ({ ...row, closed: true }));

  if (!Object.hasOwn(AGGREGATES, interval)) return direct;

  const aggInterval = interval as AggregateInterval;
  const minutes = storage.timeseries.query<Kline, [string, number, number]>(
    "SELECT symbol,interval,open_time AS openTime,close_time AS closeTime,open AS o,high AS h,low AS l,close AS c," +
    "volume AS v,quote_volume AS quoteVolume,1 AS closed FROM klines WHERE symbol=? AND interval='1m' AND open_time>=? " +
    "AND close_time<=? ORDER BY open_time",
  ).all(ticker, start, end).map(row => ({ ...row, closed: true }));

  if (!minutes.length) return direct;
  const aggregated = aggregateMinuteBars(minutes, aggInterval).filter(bar => bar.openTime >= start && bar.closeTime <= end);
  if (!direct.length) return aggregated.slice(0, limit);

  const byOpen = new Map<number, Kline>();
  for (const bar of aggregated) byOpen.set(bar.openTime, bar);
  for (const bar of direct) byOpen.set(bar.openTime, bar);
  return [...byOpen.values()].sort((a, b) => a.openTime - b.openTime).slice(0, limit);
}

export function readFunding(storage: Storage, ticker: string, start: number, end: number, limit: number) {
  return storage.timeseries.query<FundingRate, [string, number, number, number]>(
    "SELECT symbol,funding_time AS fundingTime,funding_rate AS fundingRate,mark_price AS markPrice FROM funding_rates " +
    "WHERE symbol=? AND funding_time BETWEEN ? AND ? ORDER BY funding_time LIMIT ?",
  ).all(ticker, start, end, limit);
}

export function readLiquidations(storage: Storage, ticker: string, start: number, end: number, limit: number) {
  return storage.timeseries.query(
    "SELECT symbol,side,order_type AS orderType,price,avg_price AS avgPrice,qty,filled_qty AS filledQty," +
    "trade_time AS tradeTime FROM liquidations WHERE symbol=? AND trade_time BETWEEN ? AND ? ORDER BY trade_time DESC LIMIT ?",
  ).all(ticker, start, end, limit);
}

const ledgerTypes = {
  fills: ["fills", "ts", "event_seq"],
  orders: ["orders", "created_at", null],
  algo_orders: ["algo_orders", "created_at", null],
  income: ["account_income", "ts", null],
  risk_rejects: ["risk_rejects", "ts", "seq"],
  accounts: ["account_snapshots", "ts", "seq"],
  audit: ["operation_audit", "ts", "seq"],
  runs: ["runs", "started_at", null],
} as const;

export function ledgerQuery(storage: Storage, url: URL) {
  const type = oneOf(url.searchParams.get("type") ?? "fills", "type", Object.keys(ledgerTypes) as (keyof typeof ledgerTypes)[]);
  const [table, date, seq] = ledgerTypes[type];
  const { start, end } = range(url);
  const conditions = [date + " BETWEEN ? AND ?"];
  const bindings: SQLQueryBindings[] = [start, end];
  const mode = url.searchParams.get("mode");
  const account = url.searchParams.get("accountId");
  const ticker = url.searchParams.get("symbol");
  const runId = url.searchParams.get("runId");
  const strategyId = url.searchParams.get("strategyId");

  if (type !== "audit" && mode) {
    const allowedModes = type === "runs" ? ["live", "shadow", "watcher"] as const : ["live", "shadow"] as const;
    conditions.push("mode=?");
    bindings.push(oneOf(mode, "mode", allowedModes));
  }
  if (type !== "audit" && account) { conditions.push("account_id=?"); bindings.push(account); }
  if (ticker && !["accounts", "risk_rejects", "audit", "runs"].includes(type)) { conditions.push("symbol=?"); bindings.push(ticker); }
  if (runId && ["fills", "orders", "algo_orders", "income", "risk_rejects", "runs"].includes(type)) {
    conditions.push("run_id=?");
    bindings.push(runId);
  }
  if (strategyId && ["fills", "orders", "algo_orders", "income", "runs"].includes(type)) {
    conditions.push("strategy_id=?");
    bindings.push(strategyId);
  }

  const ordered = seq && (url.searchParams.has("after_seq") || url.searchParams.has("through_seq"));
  if (ordered) {
    conditions.push(seq + ">? AND " + seq + "<=?");
    bindings.push(queryNumber(url, "after_seq", 0), queryNumber(url, "through_seq", Number.MAX_SAFE_INTEGER));
  }
  return storage.ledger.query("SELECT * FROM " + table + " WHERE " + conditions.join(" AND ") + " ORDER BY " +
    (ordered ? seq + " ASC" : date + " DESC") + " LIMIT ?").all(...bindings, queryNumber(url, "limit", 50, 1, 10_000));
}

export function pnl(storage: Storage, url: URL) {
  const value = url.searchParams.get("window") ?? "7d";
  const span = /^([1-9]\d{0,4})([dhm])$/.exec(value);
  if (!span) bad("window must use d, h or m");
  const { start } = range(url);
  const since = start || Date.now() - Number(span[1]) * (span[2] === "d" ? 86_400_000 : span[2] === "h" ? 3_600_000 : 60_000);
  const target = url.searchParams.get("target");
  const runId = url.searchParams.get("runId");
  const strategyId = url.searchParams.get("strategyId");
  const accountId = url.searchParams.get("accountId");
  const ticker = url.searchParams.get("symbol");
  const mode = url.searchParams.get("mode");
  const modes = mode ? [oneOf(mode, "mode", ["live", "shadow"])] : ["live", "shadow"];

  return modes.map(m => {
    const fills = storage.ledger.query<{ realized_pnl: number; fee: number; fee_asset: string }, SQLQueryBindings[]>(
      "SELECT realized_pnl,fee,fee_asset FROM fills WHERE mode=? AND ts>=? " +
      "AND (? IS NULL OR symbol=?) " +
      "AND (? IS NULL OR account_id=?) " +
      "AND (? IS NULL OR strategy_id=?) " +
      "AND (? IS NULL OR run_id=?) " +
      "AND (? IS NULL OR account_id=? OR strategy_id=? OR run_id=?) " +
      "ORDER BY ts,event_seq",
    ).all(m, since, ticker, ticker, accountId, accountId, strategyId, strategyId, runId, runId, target, target, target, target);

    // Accurately attribute FUNDING_FEE by run_id, strategy_id, or account_id (falling back to runs window if income lacks run_id).
    const funding = storage.ledger.query<{ asset: string; amount: number }, SQLQueryBindings[]>(
      "SELECT i.asset, SUM(CAST(i.amount AS REAL)) AS amount " +
      "FROM account_income i " +
      "LEFT JOIN runs r ON i.run_id IS NULL AND r.mode=i.mode AND r.account_id=i.account_id " +
      "  AND r.started_at<=i.ts AND (r.ended_at IS NULL OR r.ended_at>=i.ts) " +
      "WHERE i.mode=? AND i.ts>=? AND i.income_type='FUNDING_FEE' " +
      "AND (? IS NULL OR i.symbol=?) " +
      "AND (? IS NULL OR i.account_id=?) " +
      "AND (? IS NULL OR COALESCE(i.strategy_id, r.strategy_id)=?) " +
      "AND (? IS NULL OR COALESCE(i.run_id, r.run_id)=?) " +
      "AND (? IS NULL OR i.account_id=? OR COALESCE(i.strategy_id, r.strategy_id)=? OR COALESCE(i.run_id, r.run_id)=?) " +
      "GROUP BY i.asset",
    ).all(m, since, ticker, ticker, accountId, accountId, strategyId, strategyId, runId, runId, target, target, target, target);

    const fees: Record<string, number> = Object.create(null);
    let realizedPnl = 0, wins = 0, losses = 0, gains = 0, lost = 0, drawdown = 0, peak = 0, tradingEquity = 0;
    for (const fill of fills) {
      fees[fill.fee_asset] = (fees[fill.fee_asset] ?? 0) + fill.fee;
      realizedPnl += fill.realized_pnl;
      tradingEquity += fill.realized_pnl - (fill.fee_asset === "USDT" ? fill.fee : 0);
      peak = Math.max(peak, tradingEquity);
      drawdown = Math.max(drawdown, peak - tradingEquity);
      if (fill.realized_pnl > 0) { wins++; gains += fill.realized_pnl; }
      if (fill.realized_pnl < 0) { losses++; lost -= fill.realized_pnl; }
    }
    const fundingUsdt = funding.find(item => item.asset === "USDT")?.amount ?? 0;
    return {
      mode: m,
      fills: fills.length,
      realizedPnl,
      fees,
      funding,
      winRate: wins + losses ? wins / (wins + losses) : null,
      profitFactor: lost ? gains / lost : null,
      maxDrawdownUsdt: drawdown,
      netUsdt: realizedPnl - (fees.USDT ?? 0) + fundingUsdt,
    };
  });
}
