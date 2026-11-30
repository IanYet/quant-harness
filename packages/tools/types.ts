export type WorkingType = "MARK_PRICE" | "CONTRACT_PRICE";
export type TradeAction = "openLong" | "closeLong" | "openShort" | "closeShort";
export type TimeInForce = "GTC" | "IOC" | "FOK" | "GTX";

type BaseOrder = {
  symbol?: string;
  clientOrderId: string;
  protection?: "take_profit" | "stop_loss";
};

export type OrderParams = BaseOrder & (
  | { type: "MARKET"; qty: number }
  | { type: "LIMIT"; qty: number; price: number; timeInForce?: TimeInForce }
  | {
      type: "STOP_MARKET" | "TAKE_PROFIT_MARKET";
      triggerPrice: number;
      workingType?: WorkingType;
      priceProtect?: boolean;
      qty: number;
      closePosition?: false;
    }
  | {
      type: "STOP_MARKET" | "TAKE_PROFIT_MARKET";
      triggerPrice: number;
      workingType?: WorkingType;
      priceProtect?: boolean;
      closePosition: true;
      qty?: undefined;
    }
  | {
      type: "STOP" | "TAKE_PROFIT";
      qty: number;
      price: number;
      triggerPrice: number;
      timeInForce?: TimeInForce;
      workingType?: WorkingType;
      priceProtect?: boolean;
    }
  | {
      type: "TRAILING_STOP_MARKET";
      qty: number;
      callbackRate: number;
      activationPrice?: number;
      workingType?: WorkingType;
      priceProtect?: boolean;
    }
);

export type OrderRef = { orderId?: string; algoId?: string; clientOrderId?: string; symbol?: string };

export interface PositionLeg {
  symbol: string;
  side: "LONG" | "SHORT";
  qty: number;
  entryPrice: number;
  markPrice: number;
  unrealizedPnl: number;
  leverage: number;
  liquidationPrice: number;
}

export type Positions = Record<string, { long: PositionLeg; short: PositionLeg }>;

export interface AccountSnapshot {
  walletBalance: number;
  availableBalance: number;
  unrealizedPnl: number;
  marginType?: "CROSSED" | "ISOLATED";
  positionMode?: "hedge" | "oneway";
  leverages: Record<string, number>;
  balances?: Record<string, { walletBalance: number; crossWalletBalance: number }>;
}

export interface OpenOrder {
  kind: "STANDARD" | "CONDITIONAL";
  symbol: string;
  side: "BUY" | "SELL";
  positionSide: "LONG" | "SHORT" | "BOTH";
  orderType: OrderParams["type"];
  status: string;
  qty: number;
  closePosition?: boolean;
  reduceOnly?: boolean;
  price?: number;
  triggerPrice?: number;
  filledQty?: number;
  exchangeOrderId?: string;
  algoId?: string;
  actualOrderId?: string;
  clientOrderId?: string;
  clientAlgoId?: string;
  exchangeClientId?: string;
  source: "strategy" | "manual" | "external";
  runId?: string;
  strategyId?: string;
  epoch?: number;
  createdAt: number;
  updatedAt: number;
}

export interface AccountFullState extends AccountSnapshot {
  accountId: string;
  mode: "live" | "shadow";
  positions: Positions;
  openOrders: OpenOrder[];
  reconciling: boolean;
}

export interface OrderIntentStatus {
  clientOrderId: string;
  exchangeClientId: string;
  status: "prepared" | "sending" | "accepted" | "rejected" | "unknown";
  order?: OpenOrder;
}

export interface CheckpointEnvelope<T = Record<string, unknown>> {
  namespace: string;
  accountId?: string;
  version: number;
  epoch: number;
  schemaVersion: number;
  updatedAt: number;
  data: T;
}

export interface WatcherCapabilities {
  accountRead?: string[] | "*";
  notify?: boolean;
  agentTask?: boolean;
}
export type WorkerCapabilities = WatcherCapabilities;

export const klineIntervals = ["1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1M"] as const;
export type KlineInterval = typeof klineIntervals[number];
export type FuturesPeriod = "5m" | "15m" | "30m" | "1h" | "2h" | "4h" | "6h" | "12h" | "1d";

export interface Kline {
  symbol: string;
  interval: KlineInterval;
  openTime: number;
  closeTime: number;
  o: number;
  h: number;
  l: number;
  c: number;
  v: number;
  quoteVolume: number;
  closed: boolean;
}

export interface FundingRate {
  symbol: string;
  fundingTime: number;
  fundingRate: number;
  markPrice: number | null;
}

export interface MarkPrice {
  symbol: string;
  markPrice: number;
  indexPrice: number;
  fundingRate: number;
  nextFundingTime: number;
  eventTs: number;
}

export interface BookTicker {
  symbol: string;
  bid: number;
  ask: number;
  bidQty: number;
  askQty: number;
  last?: number;
  eventTs: number;
}

export interface Liquidation {
  symbol: string;
  side: "BUY" | "SELL";
  orderType: string;
  price: number;
  avgPrice: number;
  qty: number;
  filledQty: number;
  tradeTime: number;
  status?: string;
}

export interface MarketSnapshot {
  symbol: string;
  book?: BookTicker;
  mark?: MarkPrice;
  kline?: Kline;
  [key: string]: unknown;
}

export interface OrderBookSnapshot {
  lastUpdateId: number;
  E?: number;
  T?: number;
  bids: [string, string][];
  asks: [string, string][];
}

export interface ExchangeSymbolInfo {
  symbol: string;
  status: string;
  contractType: string;
  filters: Array<{ filterType: string; [key: string]: string | number }>;
  baseAsset: string;
  quoteAsset: string;
  marginAsset: string;
}

export interface Ticker24h {
  symbol: string;
  lastPrice: string;
  priceChangePercent: string;
  volume: string;
  quoteVolume: string;
}

export interface PremiumIndexSnapshot {
  symbol: string;
  markPrice: string;
  indexPrice: string;
  estimatedSettlePrice?: string;
  lastFundingRate: string;
  nextFundingTime: number;
  interestRate?: string;
  time: number;
}

export interface FundingInfo {
  symbol: string;
  adjustedFundingRateCap: string;
  adjustedFundingRateFloor: string;
  fundingIntervalHours: number;
}

export interface OpenInterestSnapshot {
  symbol: string;
  openInterest: string;
  time: number;
}

export interface OpenInterestPoint {
  symbol: string;
  sumOpenInterest: string;
  sumOpenInterestValue: string;
  timestamp: number;
}

export interface LongShortRatioPoint {
  symbol: string;
  longShortRatio: string;
  longAccount?: string;
  shortAccount?: string;
  timestamp: number;
}

export interface TakerVolumePoint {
  buySellRatio: string;
  buyVol: string;
  sellVol: string;
  timestamp: number;
}

export interface EventFrame<T = Record<string, unknown>, Topic = string> {
  seq?: number;
  coalesced?: boolean;
  ts: number;
  topic: Topic;
  source: string;
  payload: T;
}

export type MarketTopic = "kline" | "book_ticker" | "mark_price" | "liquidation" | "contract_info";

export type MarketEvent =
  | EventFrame<Kline, "market.kline">
  | EventFrame<BookTicker, "market.book_ticker">
  | EventFrame<MarkPrice, "market.mark_price">
  | EventFrame<Liquidation, "market.liquidation">
  | EventFrame<Record<string, unknown>, "market.contract_info">;

export type AccountTopic = "order" | "algo_order" | "fill" | "position" | "account" | "risk_reject";
export type AccountWatchEvent = EventFrame<Record<string, unknown> & { accountId: string }, "trade." | "shadow." | string>;

export interface TradeFill {
  accountId: string;
  symbol: string;
  tradeId: string;
  exchangeOrderId: string;
  clientOrderId?: string;
  qty: number;
  price: number;
  fee: number;
  feeAsset: string;
  realizedPnl: number;
  side: "BUY" | "SELL";
  positionSide: "LONG" | "SHORT" | "BOTH";
  ts: number;
  source: string;
  runId?: string;
  strategyId?: string;
}

export type TradeFillEvent = EventFrame<TradeFill, "trade.fill" | "shadow.fill">;
export type AlgoOrderEvent = EventFrame<OpenOrder & { accountId: string }, "trade.algo_order" | "shadow.algo_order">;

export interface NotifyRequest {
  level: "info" | "warn" | "critical";
  title: string;
  body: string;
  dedupKey?: string;
  cooldownSec?: number;
}

export interface T3ModelOption {
  id: string;
  value: string;
}

export interface T3ModelSelection {
  provider?: string;
  instanceId?: string;
  model: string;
  options?: T3ModelOption[] | Record<string, string>;
}

export interface NormalizedT3ModelSelection {
  provider: string;
  instanceId: string;
  model: string;
  options: T3ModelOption[];
}

export interface TaskRequest {
  dedupKey: string;
  prompt: string;
  title?: string;
  cooldownSec?: number;
  context?: Record<string, unknown>;
  profile?: string;
  modelSelection?: T3ModelSelection;
}

export interface AgentTaskStatus {
  taskId: string;
  status: string;
  title?: string;
  sourceScope?: string;
  profile?: string;
  modelSelection?: NormalizedT3ModelSelection;
  createdAt?: number;
  dispatchedAt?: number;
  error?: string;
}

export interface CompletionOptions {
  notify?: boolean;
  level?: "info" | "warn" | "critical";
  title?: string;
}

export type StopDecision = { retain?: OrderRef[]; cancel?: OrderRef[] };
export type StopHandler = (context: { handoverId: string; orders: OpenOrder[] }) => StopDecision | void | Promise<StopDecision | void>;
