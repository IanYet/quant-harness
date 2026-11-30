export interface BusEvent<T = Record<string, unknown>> {
  seq: number;
  ts: number;
  topic: string;
  source: string;
  payload: T;
}

export interface CoalescedEvent<T = Record<string, unknown>> {
  coalesced: true;
  ts: number;
  topic: string;
  source: string;
  payload: T;
}

export type ControlFrame =
  | { type: "gap"; topics: string[]; fromSeq: number; toSeq: number; fromTs?: number; toTs?: number }
  | { type: "watermark"; throughSeq: number }
  | { type: "heartbeat"; ts: number };

export type BusFrame = BusEvent | CoalescedEvent | ControlFrame;

export const MARKET_TOPICS = ["market.kline", "market.book_ticker", "market.mark_price", "market.liquidation", "market.contract_info"] as const;
export const COALESCED_TOPICS = new Set<string>(["market.book_ticker", "market.mark_price"]);
export const TRADING_TOPICS = ["order", "algo_order", "fill", "position", "account", "income", "risk_reject"] as const;
export const STORAGE_TOPICS = [
  "market.kline", "market.liquidation", "market.contract_info", "market.metrics", "market.funding_rate",
  "trade.*", "shadow.*", "state.checkpoint", "sys.operation", "sys.run_lifecycle", "sys.market_gap",
] as const;

export const CONSUMER_TOPICS = {
  storage: STORAGE_TOPICS,
} as const;

export function matches(topic: string, patterns: readonly string[]): boolean {
  return patterns.some(pattern => pattern === "*" || topic === pattern ||
    (pattern.endsWith(".*") && topic.startsWith(pattern.slice(0, -1))));
}
