// null skips an unavailable queue. Only an otherwise eligible exclusive
// candidate waiting on active work may request a drain.
export type Attempt<Lease extends object> = Lease | "drain" | null;

export type Reservation = {
  id: number;
  pool: string;
  keys: readonly string[];
};

export function lockSetsConflict(active: ReadonlySet<string>, keys: readonly string[]) {
  if (active.has("*")) return true;
  return keys.includes("*") ? active.size > 0 : keys.some(key => active.has(key));
}

/** A local handler can outlive its database lease. Keep its original keys
 * and slot through cancellation, even when a new dispatcher takes over. */
export class Reservations {
  private readonly local = new Map<number, Reservation>();

  constructor(private readonly locks: Set<string>) {}

  hold(entry: Reservation) {
    const keys = [...entry.keys, "job:" + entry.id];
    this.local.set(entry.id, entry);
    for (const key of keys) this.locks.add(key);
    return () => {
      this.local.delete(entry.id);
      for (const key of keys) this.locks.delete(key);
    };
  }

  /** Called inside the same transaction that grants the lease. Count each
   * writer once, whether visible in SQLite, locally, or both. */
  window(pool: string, limit: number, running: readonly number[],
    read: (id: number) => Reservation, observing: () => boolean) {
    const active = new Map(this.local);
    const locks = new Set(this.locks);
    for (const id of running) {
      if (active.has(id)) continue;
      const entry = read(id);
      active.set(id, entry);
      for (const key of entry.keys) locks.add(key);
    }
    let used = 0;
    for (const entry of active.values()) if (entry.pool === pool) used++;
    if (used >= limit || locks.has("*")) return null;
    return (id: number, keys: readonly string[]): Attempt<Reservation> => {
      if (active.has(id) || locks.has("job:" + id)) return null;
      if (keys.includes("*") && (active.size || locks.size || observing())) return "drain";
      if (lockSetsConflict(locks, keys)) return null;
      return { id, pool, keys };
    };
  }
}

/** Rotate on admission, not completion. A drain holds the turn, never a
 * lease: every poll must recheck the candidate against the live queue. */
export class FairAdmission<Kind> {
  private position = 0;
  private waiting = false;

  constructor(private readonly kinds: readonly Kind[]) {}

  get draining() {
    return this.waiting;
  }

  next<Lease extends object>(attempt: (kind: Kind) => Attempt<Lease>) {
    for (let offset = 0; offset < this.kinds.length; offset++) {
      const index = (this.position + offset) % this.kinds.length;
      const kind = this.kinds[index]!;
      const claim = attempt(kind);
      if (claim === null) continue;
      if (claim === "drain") {
        this.position = index;
        this.waiting = true;
        return null;
      }
      this.position = (index + 1) % this.kinds.length;
      this.waiting = false;
      return { kind, claim };
    }
    this.waiting = false;
    return null;
  }
}
