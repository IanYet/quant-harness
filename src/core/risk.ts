import type { ExchangeSymbolInfo, OpenOrder, OrderParams, TradeAction } from "@quant/tools";
import type { ExchangeAccount } from "./gateway";
import { legs } from "./gateway";
import { bad, Fault, flag, num, oneOf, record, str, SYMBOL } from "../shared/http";

const actions = ["openLong", "closeLong", "openShort", "closeShort"] as const;
const types = ["MARKET", "LIMIT", "STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT", "TRAILING_STOP_MARKET"] as const;
const intentKey = /^[A-Za-z0-9_-]{1,16}$/;

export type NormalizedOrder = OrderParams & {
  symbol: string;
  action: TradeAction;
  side: OpenOrder["side"];
  positionSide: "LONG" | "SHORT";
  kind: OpenOrder["kind"];
};

const directions = {
  openLong: ["BUY", "LONG"],
  closeLong: ["SELL", "LONG"],
  openShort: ["SELL", "SHORT"],
  closeShort: ["BUY", "SHORT"],
} as const;

export const isPerpetualContract = (contractType: string) =>
  contractType === "PERPETUAL" || contractType === "TRADIFI_PERPETUAL";

export const isClosing = (side: OpenOrder["side"], leg: OpenOrder["positionSide"]) =>
  (leg === "LONG" && side === "SELL") || (leg === "SHORT" && side === "BUY");

export const isOrderClosing = (order: Pick<OpenOrder, "side" | "positionSide" | "reduceOnly" | "closePosition">) =>
  isClosing(order.side, order.positionSide) ||
  (order.positionSide === "BOTH" && (order.reduceOnly === true || order.closePosition === true));

export function normalizeOrder(input: Record<string, unknown>, defaultSymbol: string, defaultClientOrderId?: string): NormalizedOrder {
  const action = oneOf(input.action, "action", actions);
  const raw = record(input.params);
  const symbol = str(raw.symbol ?? input.symbol ?? defaultSymbol, "symbol", SYMBOL);
  if (input.symbol !== undefined && symbol !== input.symbol) bad("Order symbols disagree");
  const type = oneOf(raw.type, "order type", types);
  const [side, positionSide] = directions[action];
  const closing = isClosing(side, positionSide);
  const limit = type === "LIMIT" || type === "STOP" || type === "TAKE_PROFIT";
  const trailing = type === "TRAILING_STOP_MARKET";
  const kind = type === "LIMIT" || type === "MARKET" ? "STANDARD" : "CONDITIONAL";
  const protection = raw.protection === undefined ? undefined : oneOf(raw.protection, "protection", ["take_profit", "stop_loss"]);
  if (protection && (!closing || (!limit && kind === "STANDARD"))) {
    bad("Protection requires a closing limit or conditional order");
  }

  const closePosition = flag(raw.closePosition, "closePosition", false);
  if (closePosition) {
    if (!closing || (type !== "STOP_MARKET" && type !== "TAKE_PROFIT_MARKET")) {
      bad("closePosition is only supported for closing STOP_MARKET and TAKE_PROFIT_MARKET orders");
    }
    if (raw.qty !== undefined) bad("closePosition cannot be combined with qty");
  }

  const fields: Record<string, unknown> = {
    action,
    symbol,
    type,
    side,
    positionSide,
    kind,
    protection,
    clientOrderId: str(raw.clientOrderId ?? defaultClientOrderId, "clientOrderId", intentKey),
    ...(closePosition ? { closePosition: true } : { qty: num(raw.qty, "qty", Number.MIN_VALUE) }),
  };

  if (limit) {
    fields.price = num(raw.price, "price", Number.MIN_VALUE);
    fields.timeInForce = oneOf(raw.timeInForce ?? "GTC", "timeInForce", ["GTC", "IOC", "FOK", "GTX"]);
  }
  if (kind === "CONDITIONAL") {
    fields.workingType = oneOf(raw.workingType ?? "CONTRACT_PRICE", "workingType", ["MARK_PRICE", "CONTRACT_PRICE"]);
    fields.priceProtect = flag(raw.priceProtect, "priceProtect");
    if (trailing) {
      fields.callbackRate = num(raw.callbackRate, "callbackRate", 0.1, 10);
      if (raw.activationPrice !== undefined) fields.activationPrice = num(raw.activationPrice, "activationPrice", Number.MIN_VALUE);
    } else {
      fields.triggerPrice = num(raw.triggerPrice, "triggerPrice", Number.MIN_VALUE);
    }
  }
  for (const key of ["price", "timeInForce", "triggerPrice", "workingType", "priceProtect", "callbackRate", "activationPrice"]) {
    if (raw[key] !== undefined && fields[key] === undefined) bad(key + " is not accepted for " + type);
  }
  return fields as NormalizedOrder;
}

function within(value: number, filter: Record<string, string | number>, minKey: string, maxKey: string, stepKey: string) {
  const [min, max, step] = [Number(filter[minKey]), Number(filter[maxKey]), Number(filter[stepKey])];
  const units = step ? value / step : 0;
  const epsilon = Math.min(1e-6, Math.abs(units) * Number.EPSILON * 4 + 1e-9);
  return (!min || value >= min) && (!max || value <= max) && (!step || Math.abs(units - Math.round(units)) <= epsilon);
}

export function validateFilters(order: NormalizedOrder, rules: ExchangeSymbolInfo, markPrice?: number) {
  const closePos = "closePosition" in order && order.closePosition === true;
  const qtyType = order.type === "MARKET" || order.type.endsWith("_MARKET") ? "MARKET_LOT_SIZE" : "LOT_SIZE";
  const qtyFilter = rules.filters.find(f => f.filterType === qtyType) ?? rules.filters.find(f => f.filterType === "LOT_SIZE");
  const priceFilter = rules.filters.find(f => f.filterType === "PRICE_FILTER");
  if (!qtyFilter || !priceFilter) throw new Fault(503, "RECONCILING", "Exchange price or lot-size filters unavailable");

  if (!closePos && order.qty !== undefined) {
    if (!within(order.qty, qtyFilter, "minQty", "maxQty", "stepSize")) {
      throw new Fault(422, "INVALID_ORDER", "Quantity violates exchange lot size (" + qtyType + ")");
    }
  }

  const prices = [
    ("price" in order ? order.price : undefined),
    ("triggerPrice" in order ? order.triggerPrice : undefined),
    ("activationPrice" in order ? order.activationPrice : undefined),
  ];
  if (prices.some(value => value !== undefined && !within(value, priceFilter, "minPrice", "maxPrice", "tickSize"))) {
    throw new Fault(422, "INVALID_ORDER", "Price violates exchange tick or range (PRICE_FILTER)");
  }

  // MIN_NOTIONAL applies to opening orders (closing / closePosition bypasses MIN_NOTIONAL on Binance USDⓈ-M).
  const closing = isClosing(order.side, order.positionSide);
  const minNotionalFilter = rules.filters.find(f => f.filterType === "MIN_NOTIONAL");
  if (!closing && !closePos && order.qty !== undefined && minNotionalFilter) {
    const minNotional = Number(minNotionalFilter.notional ?? minNotionalFilter.minNotional ?? 0);
    const refPrice = ("price" in order && order.price) || ("triggerPrice" in order && order.triggerPrice) || markPrice;
    if (minNotional > 0 && refPrice && refPrice > 0 && order.qty * refPrice + 1e-9 < minNotional) {
      throw new Fault(422, "INVALID_ORDER", `Order notional ${(order.qty * refPrice).toFixed(4)} is below exchange MIN_NOTIONAL ${minNotional}`);
    }
  }

  // PERCENT_PRICE bounds limit price relative to current mark price.
  const percentFilter = rules.filters.find(f => f.filterType === "PERCENT_PRICE");
  if (percentFilter && "price" in order && order.price !== undefined && markPrice && markPrice > 0) {
    const up = Number(percentFilter.multiplierUp ?? 0);
    const down = Number(percentFilter.multiplierDown ?? 0);
    if ((up > 0 && order.price > markPrice * up + 1e-9) || (down > 0 && order.price < markPrice * down - 1e-9)) {
      throw new Fault(422, "INVALID_ORDER", "Limit price violates exchange PERCENT_PRICE band");
    }
  }
}

export function checkExposure(
  order: NormalizedOrder,
  account: Pick<ExchangeAccount, "view" | "config" | "healthy" | "mark">,
  killed: boolean,
  staleMs: number,
  reservedCloseQty = 0,
) {
  const view = account.view();
  const pair = legs(view.positions, order.symbol, view.leverages[order.symbol]);
  const leg = pair[order.positionSide === "LONG" ? "long" : "short"];
  if (isClosing(order.side, order.positionSide)) {
    const closePos = "closePosition" in order && order.closePosition === true;
    if (closePos) {
      if (leg.qty <= 1e-12) throw new Fault(422, "RISK_REJECTED", "closePosition requires an open position leg");
      return;
    }
    const pending = order.kind === "CONDITIONAL" ? 0 : view.openOrders.filter(other =>
      other.symbol === order.symbol && other.kind === "STANDARD" &&
      other.side === order.side &&
      (other.positionSide === leg.side || (other.positionSide === "BOTH" && (other.reduceOnly === true || other.closePosition === true))))
      .reduce((sum, other) => sum + Math.max(0, other.qty - (other.filledQty ?? 0)), reservedCloseQty);
    if ((order.qty ?? 0) > Math.max(0, leg.qty - pending) + Math.max(1e-12, leg.qty * 1e-10)) {
      throw new Fault(422, "RISK_REJECTED", "Requested close exceeds the unreserved position leg");
    }
    return;
  }
  // Minimalist hard risk: Kill Switch + ready + maxLeverage + fresh mark.
  // No maxOrderNotionalUsd cap and no daily drawdown breaker (naturally supports all-in orders).
  if (killed) throw new Fault(422, "KILL_SWITCH_ACTIVE", "Opening orders are disabled");
  if (view.reconciling || !account.healthy().ready) throw new Fault(503, "RECONCILING", "Account is verifying exchange state");
  if (view.positionMode === "oneway") {
    const opposite = pair[order.positionSide === "LONG" ? "short" : "long"];
    if (opposite.qty > 1e-12) {
      throw new Fault(422, "RISK_REJECTED", `Close existing ${opposite.side} position before opening ${order.positionSide} in one-way mode`);
    }
  }
  if (leg.leverage > account.config.risk.maxLeverage) throw new Fault(422, "RISK_REJECTED", "Position leverage exceeds the current cap");
  const mark = account.mark(order.symbol);
  if (!mark || Date.now() - mark.ts > staleMs || !(mark.price > 0)) {
    throw new Fault(503, "MARKET_STALE", "No fresh mark for " + order.symbol);
  }
}
