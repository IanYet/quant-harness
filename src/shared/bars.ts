import type { Kline, KlineInterval } from "@quant/tools";

export const AGGREGATES = { "5m": 5, "15m": 15, "1h": 60, "4h": 240, "1d": 1440 } as const;
export type AggregateInterval = keyof typeof AGGREGATES;
export const MINUTE = 60_000;

export function aggregateBucket(symbol: string, interval: AggregateInterval, bucketStart: number, constituents: Kline[]): Kline | null {
  if (!constituents.length) return null;
  const duration = AGGREGATES[interval] * MINUTE;
  let first = constituents[0];
  let last = constituents[0];
  let high = -Infinity;
  let low = Infinity;
  let volume = 0;
  let quoteVolume = 0;
  for (const bar of constituents) {
    if (bar.openTime < first.openTime) first = bar;
    if (bar.openTime > last.openTime) last = bar;
    high = Math.max(high, bar.h);
    low = Math.min(low, bar.l);
    volume += bar.v;
    quoteVolume += bar.quoteVolume;
  }
  return {
    symbol,
    interval,
    openTime: bucketStart,
    closeTime: bucketStart + duration - 1,
    o: first.o,
    c: last.c,
    h: high,
    l: low,
    v: volume,
    quoteVolume,
    closed: true,
  };
}

export function aggregateMinuteBars(minuteBars: Kline[], interval: AggregateInterval): Kline[] {
  if (!minuteBars.length) return [];
  const duration = AGGREGATES[interval] * MINUTE;
  const groups = new Map<number, Kline[]>();
  const symbol = minuteBars[0].symbol;
  for (const bar of minuteBars) {
    if (!bar.closed) continue;
    const start = Math.floor(bar.openTime / duration) * duration;
    const list = groups.get(start) ?? [];
    list.push(bar);
    groups.set(start, list);
  }
  const results: Kline[] = [];
  for (const start of [...groups.keys()].sort((a, b) => a - b)) {
    const agg = aggregateBucket(symbol, interval, start, groups.get(start)!);
    if (agg) results.push(agg);
  }
  return results;
}

export class MinuteBars {
  private readonly minutes = new Map<string, Map<number, Kline>>();
  private readonly emitted = new Map<string, number>();

  private collect(bars: Map<number, Kline>, start: number, duration: number): Kline[] {
    const found: Kline[] = [];
    for (let minute = start; minute < start + duration; minute += MINUTE) {
      const constituent = bars.get(minute);
      if (constituent) found.push(constituent);
    }
    return found;
  }

  add(bar: Kline): Kline[] {
    if (!bar.closed || bar.interval !== "1m") return [];
    const bars = this.minutes.get(bar.symbol) ?? new Map<number, Kline>();
    this.minutes.set(bar.symbol, bars);
    bars.set(bar.openTime, bar);
    const results: Kline[] = [];
    for (const [interval, count] of Object.entries(AGGREGATES) as Array<[AggregateInterval, number]>) {
      const duration = count * MINUTE;
      const currentStart = Math.floor(bar.openTime / duration) * duration;
      const key = bar.symbol + ":" + interval;
      const lastEmitted = this.emitted.get(key) ?? -1;

      // Flush any completed earlier bucket even if its final 1m bar was missing.
      const prevStart = currentStart - duration;
      if (prevStart > lastEmitted) {
        const prevConstituents = this.collect(bars, prevStart, duration);
        if (prevConstituents.length) {
          const prevAgg = aggregateBucket(bar.symbol, interval, prevStart, prevConstituents);
          if (prevAgg) {
            this.emitted.set(key, prevStart);
            results.push(prevAgg);
          }
        }
      }

      // Emit current bucket when its closing minute arrives, tolerating interior missing 1m bars.
      if (bar.openTime === currentStart + duration - MINUTE && currentStart > (this.emitted.get(key) ?? -1)) {
        const constituents = this.collect(bars, currentStart, duration);
        const agg = aggregateBucket(bar.symbol, interval, currentStart, constituents);
        if (agg) {
          this.emitted.set(key, currentStart);
          results.push(agg);
        }
      }
    }
    if (bars.size > 3000) {
      const cutoff = bar.openTime - 2 * 1440 * MINUTE;
      for (const time of bars.keys()) if (time < cutoff) bars.delete(time);
    }
    return results;
  }

  remove(symbol: string) {
    this.minutes.delete(symbol);
    for (const interval of Object.keys(AGGREGATES)) this.emitted.delete(symbol + ":" + interval);
  }
}

export function intervalMinutes(interval: KlineInterval): number {
  const table: Record<KlineInterval, number> = {
    "1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "2h": 120,
    "4h": 240, "6h": 360, "8h": 480, "12h": 720, "1d": 1440, "3d": 4320, "1w": 10_080, "1M": 44_640,
  };
  return table[interval];
}
