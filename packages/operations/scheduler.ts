import type { Claim } from "./store";

export type Schedule<T> = {
  readonly binding: T;
  id: string;
  dueAt: number;
  // Stable order among equally due peers, even when their IDs are random.
  sequence?: number;
  running: boolean;
  priority: number;
  lane: number;
  limits: readonly { key: string; max: number }[];
  leaseMs: number;
  // Null means that the registration cannot currently supply a grant.
  readonly resources: readonly string[] | null;
};

type Position = Pick<Schedule<unknown>, "sequence" | "id">;
function comparePosition(a: Position, b: Position) {
  return (a.sequence ?? 0) - (b.sequence ?? 0) || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
}

type Reservation = Pick<Schedule<unknown>, "id" | "limits"> & { resources: readonly string[] };
type Storage = {
  write<T>(action: () => T): T;
  now(): number;
  start(id: string, now: number, leaseMs: number): Claim;
  yield(claim: Claim): void;
};

export function lockSetsConflict(active: ReadonlySet<string>, keys: readonly string[]) {
  if (active.has("*")) return true;
  return keys.includes("*") ? active.size > 0 : keys.some(key => active.has(key));
}

// Cancellation or dispatcher replacement can precede completion of local
// I/O. The original reservation lives until the handler's finally block.
const held = new WeakMap<Set<string>, Map<string, Reservation>>();

export class Scheduler<T> {
  private readonly local: Map<string, Reservation>;
  private readonly served = new Map<number, Position>();
  private readonly since = new Map<number, number>();
  private turn = 0;
  private cursor = -1;
  private drain?: string;

  constructor(private readonly store: Storage, private readonly read: (now: number) => readonly Schedule<T>[],
    private readonly locks: Set<string>, private readonly maxBypasses: number) {
    if (!Number.isSafeInteger(maxBypasses) || maxBypasses < 1) throw Error("Invalid scheduling bound");
    this.local = held.get(locks) ?? new Map();
    held.set(locks, this.local);
  }

  get draining() { return this.drain !== undefined; }

  claim() {
    if (this.locks.has("*")) return null;
    const leased = this.store.write(() => {
      const now = this.store.now();
      const selected = this.select(now);
      if (!selected) return null;
      const { row, reservation } = selected;
      const binding = row.binding;
      const claim = this.store.start(row.id, this.store.now(), row.leaseMs);
      return { claim, binding, reservation, priority: row.priority, lane: row.lane, sequence: row.sequence };
    });
    if (!leased) return null;
    const { claim, reservation, priority, lane } = leased;
    this.cursor = lane;
    this.served.set(lane, { id: claim.id, sequence: leased.sequence });
    this.since.set(lane, ++this.turn);
    this.local.set(claim.id, reservation);
    for (const key of reservation.resources) this.locks.add(key);
    return {
      claim, binding: leased.binding,
      release: () => {
        if (this.local.get(claim.id) !== reservation) return;
        this.local.delete(claim.id);
        for (const key of reservation.resources) this.locks.delete(key);
      },
      // Inspect contention and relinquish the lease under one writer lock.
      // The caller has already persisted its receipt, so it can safely stop.
      yieldToReady: () => this.store.write(() => {
        if (this.local.get(claim.id) !== reservation) throw Error("Released reservation");
        const winner = this.select(this.store.now(), { reservation, priority });
        if (!winner && !this.draining) return false;
        this.store.yield(claim);
        return true;
      }),
    };
  }

  private select(now: number, current?: { reservation: Reservation; priority: number }) {
    const active = new Map(this.local);
    const busy = new Set(this.locks);
    if (current) {
      active.delete(current.reservation.id);
      for (const key of current.reservation.resources) busy.delete(key);
    }
    const due: Schedule<T>[] = [];
    for (const row of this.read(now)) {
      if (row.id === current?.reservation.id) continue;
      if (row.limits.some(limit => !Number.isSafeInteger(limit.max) || limit.max < 1))
        throw Error("Invalid operation limits");
      if (row.dueAt <= now) due.push(row);
      else if (row.running && !active.has(row.id)) {
        const resources = row.resources;
        if (!resources) throw Error("Missing active reservation");
        active.set(row.id, { id: row.id, limits: row.limits, resources });
        busy.add(row.id);
        for (const key of resources) busy.add(key);
      }
    }
    if (busy.has("*")) return null;
    const usage = new Map<string, number>();
    for (const entry of active.values())
      for (const { key } of entry.limits) usage.set(key, (usage.get(key) ?? 0) + 1);

    // Rotate equal peers on successful admissions. Bound postponement by
    // admissions, not elapsed time, including when the clock is frozen.
    const lanes = new Set(due.map(row => row.lane));
    for (const lane of this.since.keys()) if (!lanes.has(lane)) this.since.delete(lane);
    for (const lane of lanes) if (!this.since.has(lane)) this.since.set(lane, this.turn);
    const age = (row: Schedule<T>) => this.turn - this.since.get(row.lane)!;
    const overdue = (row: Schedule<T>) => age(row) >= this.maxBypasses ? age(row) : 0;
    const afterCursor = (row: Schedule<T>) => Number(row.lane <= this.cursor);
    const afterPeer = (row: Schedule<T>) => {
      const last = this.served.get(row.lane);
      return Number(!!last && comparePosition(row, last) <= 0);
    };
    due.sort((a, b) => overdue(b) - overdue(a) || b.priority - a.priority ||
      Number(b.id === this.drain) - Number(a.id === this.drain) ||
      afterCursor(a) - afterCursor(b) || a.lane - b.lane || a.dueAt - b.dueAt ||
      afterPeer(a) - afterPeer(b) || comparePosition(a, b));

    this.drain = undefined;
    for (const row of due) {
      if (current && row.priority < current.priority && !overdue(row)) continue;
      if (busy.has(row.id) || row.limits.some(({ key, max }) => (usage.get(key) ?? 0) >= max)) continue;
      const keys = row.resources;
      if (!keys) continue;
      if (keys.includes("*") && busy.size) {
        this.drain = row.id;
        return null;
      }
      if (lockSetsConflict(busy, keys)) continue;
      return { row, reservation: { id: row.id, limits: row.limits, resources: [row.id, ...keys] } };
    }
    return null;
  }
}
