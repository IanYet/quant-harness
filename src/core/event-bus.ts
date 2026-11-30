import type { Database } from "bun:sqlite";
import { COALESCED_TOPICS, CONSUMER_TOPICS, MARKET_TOPICS, matches } from "../shared/events";
import type { BusEvent, BusFrame, CoalescedEvent } from "../shared/events";
import { bad } from "../shared/http";

export type Emit = (topic: string, source: string, payload: Record<string, unknown>, ts?: number) => BusEvent;
type Consumer = keyof typeof CONSUMER_TOPICS;
type Subscription = {
  topics: readonly string[];
  filter?: (event: BusEvent | CoalescedEvent) => boolean;
  after?: number;
  queueSize?: number;
};

export interface PruneOptions {
  now?: number;
  criticalRetentionMs?: number;
  privateKeyTtlMs?: number;
  intentTtlMs?: number;
  runTtlMs?: number;
  fillTtlMs?: number;
  auxTtlMs?: number;
}

const DAY = 86_400_000;
const durable = (topic: string) => !topic.startsWith("market.");

class LiveChannel {
  private readonly ordered: BusFrame[] = [];
  private readonly coalesced = new Map<string, CoalescedEvent>();
  private waiter?: (frame: BusFrame | undefined) => void;
  private closed = false;

  constructor(private readonly capacity: number) {}

  offerOrdered(frame: BusFrame): boolean {
    if (this.closed) return false;
    if (this.waiter) {
      const resolve = this.waiter;
      this.waiter = undefined;
      resolve(frame);
      return true;
    }
    if (this.ordered.length >= this.capacity) {
      this.close();
      return false;
    }
    this.ordered.push(frame);
    return true;
  }

  offerCoalesced(key: string, frame: CoalescedEvent) {
    if (this.closed) return;
    if (this.waiter) {
      const resolve = this.waiter;
      this.waiter = undefined;
      resolve(frame);
      return;
    }
    // Overwrites older frame for the same (topic, source, symbol) in place — bounded memory, zero lag.
    this.coalesced.set(key, frame);
  }

  take(): Promise<BusFrame | undefined> {
    if (this.ordered.length) return Promise.resolve(this.ordered.shift());
    if (this.coalesced.size) {
      const entry = this.coalesced.entries().next().value!;
      this.coalesced.delete(entry[0]);
      return Promise.resolve(entry[1]);
    }
    if (this.closed) return Promise.resolve(undefined);
    return new Promise(resolve => { this.waiter = resolve; });
  }

  close() {
    this.closed = true;
    this.ordered.length = 0;
    this.coalesced.clear();
    this.waiter?.(undefined);
    this.waiter = undefined;
  }
}

export class EventBus {
  private next: number;
  private reserved: number;
  private published: number;
  private readonly ring: Array<BusEvent | undefined>;
  private offset = 0;
  private length = 0;
  private readonly listeners = new Set<(event: BusEvent) => void>();
  private readonly coalescedListeners = new Set<(key: string, event: CoalescedEvent) => void>();
  private readonly latest = new Map<string, CoalescedEvent>();
  private readonly startedAt = Date.now();

  constructor(readonly db: Database, private readonly ringSize = 20_000, private readonly blockSize = 4096) {
    if (ringSize < 1 || blockSize < 1) throw new Error("Invalid bus capacity");
    this.reserved = db.query<{ reserved_until: number }, []>("SELECT reserved_until FROM sequence_state").get()!.reserved_until;
    this.published = this.reserved;
    this.next = this.reserved + 1;
    this.ring = new Array(ringSize);
  }

  get watermark() { return this.published; }
  get ringLength() { return this.length; }
  get latestCount() { return this.latest.size; }

  subscribe(listener: (event: BusEvent) => void) {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  }

  private reserve(count: number) {
    const needed = this.next + count - 1;
    if (needed <= this.reserved) return;
    const boundary = this.reserved + Math.ceil((needed - this.reserved) / this.blockSize) * this.blockSize;
    if (!Number.isSafeInteger(boundary)) throw new Error("Event sequence exhausted");
    this.db.query("UPDATE sequence_state SET reserved_until=?").run(boundary);
    this.reserved = boundary;
  }

  commit<T>(write: (emit: Emit) => T, capacity = 1): T {
    this.reserve(capacity);
    const frames: BusEvent[] = [];
    const result = this.db.transaction(() => write((topic, source, payload, ts = Date.now()) => {
      if (COALESCED_TOPICS.has(topic)) throw new Error("Coalesced topic " + topic + " must use publishLatest()");
      if (frames.length >= capacity) throw new Error("Transaction exceeds event reservation");
      const event: BusEvent = { seq: this.next++, ts, topic, source, payload };
      if (durable(topic)) {
        this.db.query("INSERT INTO critical_events(seq, topic, ts, envelope) VALUES (?,?,?,?)")
          .run(event.seq, topic, ts, JSON.stringify(event));
      }
      frames.push(event);
      return event;
    })).immediate();
    for (const frame of frames) this.broadcast(frame);
    return result;
  }

  publish(topic: string, source: string, payload: Record<string, unknown>, ts = Date.now()): BusEvent {
    if (COALESCED_TOPICS.has(topic)) throw new Error("Coalesced topic " + topic + " must use publishLatest()");
    if (durable(topic)) return this.commit(emit => emit(topic, source, payload, ts));
    this.reserve(1);
    const event: BusEvent = { seq: this.next++, ts, topic, source, payload };
    this.broadcast(event);
    return event;
  }

  /**
   * High-frequency coalescing snapshot channel for market.book_ticker and market.mark_price.
   * Never allocates seq, never touches SQLite, never enters the ordered ring buffer.
   */
  publishLatest(topic: string, source: string, symbol: string, payload: Record<string, unknown>, ts = Date.now()): CoalescedEvent {
    const key = `${topic}:${source}:${symbol}`;
    const event: CoalescedEvent = { coalesced: true, ts, topic, source, payload };
    this.latest.set(key, event);
    for (const listener of this.coalescedListeners) listener(key, event);
    return event;
  }

  clearLatest(source: string, symbol: string) {
    for (const topic of COALESCED_TOPICS) this.latest.delete(`${topic}:${source}:${symbol}`);
  }

  private broadcast(event: BusEvent) {
    this.published = event.seq;
    const tail = (this.offset + this.length) % this.ringSize;
    this.ring[tail] = event;
    if (this.length < this.ringSize) this.length++;
    else this.offset = (this.offset + 1) % this.ringSize;
    for (const listener of this.listeners) listener(event);
  }

  private snapshot(after: number) {
    const frames: BusEvent[] = [];
    for (let i = 0; i < this.length; i++) {
      const frame = this.ring[(this.offset + i) % this.ringSize]!;
      if (frame.seq > after) frames.push(frame);
    }
    return frames;
  }

  follow(opts: Subscription) {
    const through = this.published;
    const after = opts.after ?? through;
    if (after > through) bad("after_seq exceeds the published waterline");
    const accepts = (e: BusEvent | CoalescedEvent) => matches(e.topic, opts.topics) && (!opts.filter || opts.filter(e));
    const wantsCoalesced = [...COALESCED_TOPICS].some(topic => matches(topic, opts.topics));
    const wantsOrdered = opts.topics.some(pattern => !COALESCED_TOPICS.has(pattern));

    const replay = wantsOrdered ? this.snapshot(after) : [];
    const beforeRing = wantsOrdered ? (replay[0]?.seq ?? through + 1) - 1 : after;
    const initialCoalesced = wantsCoalesced ? [...this.latest.values()].filter(accepts) : [];

    const channel = new LiveChannel(opts.queueSize ?? 1000);
    const orderedListener = (event: BusEvent) => {
      if (accepts(event) && !channel.offerOrdered(event)) close();
    };
    const coalescedListener = (key: string, event: CoalescedEvent) => {
      if (accepts(event)) channel.offerCoalesced(key, event);
    };
    const close = () => {
      this.listeners.delete(orderedListener);
      this.coalescedListeners.delete(coalescedListener);
      clearInterval(timer);
      channel.close();
    };
    const timer = setInterval(() => {
      if (!channel.offerOrdered({ type: "watermark", throughSeq: this.published })) close();
    }, 5000);

    if (wantsOrdered) this.listeners.add(orderedListener);
    if (wantsCoalesced) this.coalescedListeners.add(coalescedListener);

    const db = this.db;
    const startedAt = this.startedAt;

    async function* frames(): AsyncGenerator<BusFrame> {
      try {
        if (wantsOrdered) {
          const orderedMarket = MARKET_TOPICS.filter(topic => !COALESCED_TOPICS.has(topic) && matches(topic, opts.topics));
          if (beforeRing > after && orderedMarket.length) {
            yield {
              type: "gap",
              topics: orderedMarket,
              fromSeq: after + 1,
              toSeq: beforeRing,
              toTs: replay[0]?.ts ?? Math.max(Date.now(), startedAt),
            };
          }
          let cursor = after;
          const read = db.query<{ seq: number; envelope: string }, [number, number]>(
            "SELECT seq,envelope FROM critical_events WHERE seq>? AND seq<=? ORDER BY seq LIMIT 200");
          while (cursor < beforeRing) {
            const rows = read.all(cursor, beforeRing);
            if (!rows.length) break;
            for (const row of rows) {
              const e = JSON.parse(row.envelope) as BusEvent;
              if (accepts(e)) yield e;
              cursor = row.seq;
            }
            if (rows.length === 200) await Bun.sleep(0);
          }
          for (const event of replay) if (accepts(event)) yield event;
          yield { type: "watermark", throughSeq: through };
        }
        for (const latestFrame of initialCoalesced) yield latestFrame;
        for (;;) {
          const frame = await channel.take();
          if (frame === undefined) return;
          yield frame;
        }
      } finally {
        close();
      }
    }
    return { frames: frames(), close };
  }

  ack(consumer: Consumer, seq: number) {
    if (seq > this.published) bad("Acknowledgement exceeds published waterline");
    this.db.query("UPDATE consumer_ack SET through_seq=MAX(through_seq,?) WHERE consumer=?").run(seq, consumer);
  }

  prune(opts: PruneOptions = {}) {
    const now = opts.now ?? Date.now();
    const criticalCutoff = now - (opts.criticalRetentionMs ?? 30 * DAY);
    const privateKeyCutoff = now - (opts.privateKeyTtlMs ?? 14 * DAY);
    const intentCutoff = now - (opts.intentTtlMs ?? 30 * DAY);
    const runCutoff = now - (opts.runTtlMs ?? 30 * DAY);
    const fillCutoff = now - (opts.fillTtlMs ?? 14 * DAY);
    const auxCutoff = now - (opts.auxTtlMs ?? 7 * DAY);

    return this.db.transaction(() => {
      const acked = this.db.query(
        "DELETE FROM critical_events WHERE seq IN (SELECT seq FROM critical_events WHERE seq<=" +
        "(SELECT MIN(through_seq) FROM consumer_ack) OR ts<? ORDER BY seq LIMIT 2000)",
      ).run(criticalCutoff).changes;
      const keys = this.db.query(
        "DELETE FROM private_event_keys WHERE key IN (SELECT key FROM private_event_keys WHERE ts<? LIMIT 5000)",
      ).run(privateKeyCutoff).changes;
      const intents = this.db.query(
        "DELETE FROM order_intents WHERE rowid IN (SELECT rowid FROM order_intents WHERE updated_at<? " +
        "AND status IN ('rejected','accepted') " +
        "AND (managing_run_id IS NULL OR managing_run_id NOT IN (SELECT run_id FROM active_runs WHERE status IN ('starting','active','handover'))) " +
        "AND (status='rejected' OR json_extract(result_json,'$.order.status') NOT IN ('NEW','PARTIALLY_FILLED','TRIGGERING','TRIGGERED')) " +
        "LIMIT 2000)",
      ).run(intentCutoff).changes;
      const runs = this.db.query(
        "DELETE FROM active_runs WHERE run_id IN (SELECT run_id FROM active_runs WHERE status IN ('stopped','completed','failed','interrupted') AND ended_at<? LIMIT 1000)",
      ).run(runCutoff).changes;
      const fills = this.db.query(
        "DELETE FROM recent_fills WHERE rowid IN (SELECT rowid FROM recent_fills WHERE ts<? LIMIT 5000)",
      ).run(fillCutoff).changes;
      const notifySent = this.db.query("DELETE FROM notify_outbox WHERE sent IS NOT NULL AND sent<?").run(auxCutoff).changes;
      this.db.query("DELETE FROM notify_cooldown WHERE expires<?").run(now - DAY);
      this.db.query("DELETE FROM t3_dispatches WHERE created_at<?").run(auxCutoff);
      this.db.query("DELETE FROM t3_cooldown WHERE expires<?").run(now - DAY);
      return { criticalEvents: acked, privateEventKeys: keys, orderIntents: intents, activeRuns: runs, recentFills: fills, notifySent };
    }).immediate();
  }

  pending(consumer: Consumer) {
    const { through_seq } = this.db.query<{ through_seq: number }, [string]>("SELECT through_seq FROM consumer_ack WHERE consumer=?").get(consumer)!;
    const durableCount = this.db.query<{ n: number }, [number]>("SELECT COUNT(*) AS n FROM critical_events WHERE seq>?").get(through_seq)!.n;
    return durableCount + this.snapshot(through_seq).filter(event => !durable(event.topic)).length;
  }

  replay(topic: string, after: number, through: number, limit = 1000) {
    return this.db.query<{ envelope: string }, [string, number, number, number]>(
      "SELECT envelope FROM critical_events WHERE topic=? AND seq>? AND seq<=? ORDER BY seq LIMIT ?")
      .all(topic, after, through, limit).map(row => JSON.parse(row.envelope) as BusEvent);
  }
}
