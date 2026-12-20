import { createHash } from "node:crypto";
import { z } from "zod";
import { itemKey } from "@podible/engine/item";
import { feedEvidence, validateMatches, type FeedEntry, type FeedMatch, type IdentityAdapter } from "./feed-identity";

// Cache only typed routing decisions. Identity-only receipts intentionally omit
// reuseOnly, so they cannot authorize a download after a busy-item wait.
const route = z.object({ item: z.number().int().nonnegative(), reason: z.string(),
  releaseIndexes: z.array(z.number().int().nonnegative()), reuseOnly: z.boolean().optional() }).strict();
const savedRoutes = z.record(z.string(), z.array(route));
export function feedDecisions(input: unknown, save: (next: z.infer<typeof savedRoutes>) => void) {
  const rows = savedRoutes.parse(input);
  return {
    read: (id: string) => rows[id],
    write(decisions: z.infer<typeof savedRoutes>) {
      Object.assign(rows, savedRoutes.parse(decisions));
      save(rows);
    },
  };
}
export type FeedDecisions = ReturnType<typeof feedDecisions>;

export async function rememberFeedMatch<T, M extends FeedMatch>(
  decisions: FeedDecisions | undefined, name: string, entries: FeedEntry[], batch: T[],
  adapter: IdentityAdapter<T, M>, matchBatch: (pending: T[]) => Promise<M[]>,
  revision?: (item: T) => string,
): Promise<M[]> {
  if (!decisions) {
    const matches = await matchBatch(batch);
    validateMatches(adapter, batch, entries, matches);
    return matches;
  }
  // Acquisition retries can lose already dispatched siblings or move across
  // batch boundaries. Keep one receipt per scope, but checkpoint once per call.
  // Retained-work consumers still evaluate their entire batch as a unit.
  const evidence = feedEvidence(entries);
  const groups = revision ? batch.map(item => [item]) : [batch];
  const pending: T[] = [], known: M[] = [];
  const writes: z.infer<typeof savedRoutes> = {};
  const destinations = new Map<string, { key: string; item: number }>();
  for (const group of groups) {
    const key = createHash("sha256").update(JSON.stringify(revision
      ? [name, evidence, group[0], revision(group[0]!)] : [name, evidence, group])).digest("hex");
    const saved = decisions.read(key);
    if (!saved) {
      writes[key] = [];
      pending.push(...group);
      group.forEach((target, item) => destinations.set(itemKey(adapter.reference(target)), { key, item }));
      continue;
    }
    for (const { item, releaseIndexes, reason, reuseOnly } of saved) {
      if (!group[item]) throw new Error("Feed decision outside its batch");
      known.push({ ...adapter.restore(group[item], releaseIndexes), reason,
        ...(reuseOnly === undefined ? {} : { reuseOnly }) });
    }
  }
  validateMatches(adapter, batch, entries, known);
  if (!pending.length) return known;
  const fresh = await matchBatch(pending);
  validateMatches(adapter, pending, entries, fresh);
  for (const match of fresh) {
    const { key, item } = destinations.get(itemKey(adapter.reference(match)))!;
    writes[key]!.push({ item, releaseIndexes: match.releaseIndexes, reason: match.reason,
      ...(match.reuseOnly === undefined ? {} : { reuseOnly: match.reuseOnly }) });
  }
  decisions.write(writes);
  return [...known, ...fresh];
}
