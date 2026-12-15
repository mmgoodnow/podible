// null skips an unavailable queue. Only an otherwise eligible exclusive
// candidate waiting on active work may request a drain.
export type Attempt<Lease extends object> = Lease | "drain" | null;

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
