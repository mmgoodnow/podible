import type { CatalogIndex, FeedChange, FeedDecision, FeedInput, FeedState } from "./values/engine";
import type { Id, Instant } from "./values/evidence";
import { bestClaim, compareId } from "./offer";

export function eligible(catalog: CatalogIndex, item: Id, at: Instant) {
  return catalog.items.some(i => i.id === item && !i.unknownEligibility &&
    (i.eligibleAt === undefined || i.eligibleAt <= at));
}

// A discovery decision handles the whole reading. It grants no transfer or
// publication. Only the normal acquisition step may inspect or select a copy.
export function consider(state: FeedState, { at, event: { reading } }: FeedInput): FeedDecision {
  const { catalog, policy } = state;
  const key = reading.key.input;
  const changes = state.items.map(({ item, active, owners }): FeedChange => {
    if (key.work !== catalog.work || key.catalog !== catalog.revision ||
        !catalog.items.some(i => i.id === item && i.format === key.format))
      return { item, kind: "ignore", reason: "stale" };
    if (owners.some(o => o.delivered)) return { item, kind: "ignore", reason: "duplicate" };
    if (!eligible(catalog, item, at)) return { item, kind: "remember", reason: "ineligible" };
    if (active === "unverified" || (active && (active.item !== item || active.status !== "active")))
      return { item, kind: "remember", reason: "unverified" };

    const evaluation = { catalog, policy, versions: active ? [active] : [] };
    const relevant = reading.results.some(row => {
      if (row.conflicts.some(c => !c.item || c.item === item)) return false;
      const choice = bestClaim(evaluation, row.prospects, item);
      if (!choice) return false;
      const current = active?.content;
      if (current?.kind !== "parts") return true;
      // A played prefix is gap-free. Repeating a held position can still
      // introduce a new stated end. Grade already checked edition and group.
      const next = choice.claim.coverage;
      return next.kind === "parts" &&
        (next.parts.some(p => p.position > current.parts.length) ||
          (next.end.kind === "stated" && next.end.total > current.parts.length));
    });
    if (!relevant) return active ? { item, kind: "ignore", reason: "not-better" } :
      { item, kind: "remember", reason: "unresolved" };

    const reason = active ? "upgrade" : "initial";
    if (!owners.length) return { item, kind: "open", reason };
    if (owners.length !== 1 || owners[0]!.busy) return { item, kind: "retry", reason: "busy" };
    if (owners[0]!.pendingAfterDelivery > policy.maxBatch) return { item, kind: "retry", reason: "capacity" };
    return { item, kind: "deliver", reason, job: owners[0]!.job };
  });
  return { changes: changes.sort((a, b) => compareId(a.item, b.item)) };
}
