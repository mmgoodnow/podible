import { createHash } from "node:crypto";
import { z } from "zod";
import { itemKey, type LibraryItemRef } from "@podible/engine/item";
import type { FeedMatch } from "@podible/engine/feed";
export type { FeedMatch };

const id = z.number().int().positive();
export const feedBatch = z.object({
  releaseIds: z.array(id).min(1).max(100),
  shareIdentity: z.literal(1).optional(),
}).strict();

// A receipt is scoped to one ordered inbox batch. Missing keys mean unknown;
// an empty array means this item was checked and had no plausible matches.
export const identityReceipt = z.object({
  evidence: z.string(),
  // Keep the serialized field name for queued and replayed jobs.
  byTarget: z.record(z.string(), z.array(id).max(100)),
}).strict();
export type IdentityReceipt = z.infer<typeof identityReceipt>;

const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

export type FeedEntry = {
  id: number;
  result: { mediaType: string; title: string; provider: string; raw: Record<string, unknown> };
};

// Bump when the matching contract changes. URLs and swarm stats are not identity.
export function feedEvidence(entries: FeedEntry[]) {
  return digest(["work-match-v1", ...entries.map(({ id, result }) =>
    [id, result.mediaType, result.title, result.provider, result.raw.attr])]);
}

export type IdentityAdapter<T, M extends FeedMatch> = {
  reference: (item: T | M) => LibraryItemRef;
  fields: (item: T) => unknown;
  restore: (item: T, releaseIndexes: number[]) => M;
};

function fingerprint<T, M extends FeedMatch>(adapter: IdentityAdapter<T, M>, item: T) {
  return digest([itemKey(adapter.reference(item)), adapter.fields(item)]);
}

export function validateMatches<T, M extends FeedMatch>(
  adapter: IdentityAdapter<T, M>, items: T[], entries: FeedEntry[], matches: M[],
) {
  const allowed = new Set(items.map(item => itemKey(adapter.reference(item))));
  for (const match of matches) {
    const ref = adapter.reference(match);
    if (!allowed.has(itemKey(ref)) || !match.releaseIndexes.length ||
        match.releaseIndexes.some(i => !Number.isInteger(i) || entries[i]?.result.mediaType !== ref.media) ||
        typeof match.reason !== "string" || !match.reason.trim())
      throw new Error("Feed matcher returned an unknown scope/release or missing evidence");
  }
}

export function identityByItem<T, M extends FeedMatch>(
  adapter: IdentityAdapter<T, M>, items: T[], entries: FeedEntry[], matches: M[],
) {
  const keys = new Map(items.map(t => [itemKey(adapter.reference(t)), fingerprint(adapter, t)]));
  const byTarget: IdentityReceipt["byTarget"] = {};
  for (const key of keys.values()) byTarget[key] = [];
  for (const match of matches) {
    const key = keys.get(itemKey(adapter.reference(match)))!;
    byTarget[key] = [...new Set([...byTarget[key], ...match.releaseIndexes.map(i => entries[i].id)])];
  }
  return byTarget;
}

export async function matchUnidentified<T, M extends FeedMatch>(
  items: T[], adapter: IdentityAdapter<T, M>, receipt: IdentityReceipt | undefined,
  entries: FeedEntry[], match: (pending: T[]) => Promise<M[]>,
) {
  const pending: T[] = [];
  const known: M[] = [];
  for (const item of items) {
    const ids = receipt?.byTarget[fingerprint(adapter, item)];
    if (!ids) pending.push(item);
    else if (ids.length) {
      const releaseIndexes = ids.map(id => entries.findIndex(entry => entry.id === id));
      if (releaseIndexes.includes(-1)) throw new Error("Identity receipt refers to another batch");
      known.push(adapter.restore(item, releaseIndexes));
    }
  }
  if (!pending.length) return known;
  const fresh = await match(pending);
  validateMatches(adapter, pending, entries, fresh);
  return [...fresh, ...known];
}

// This cache belongs to one worker. Only work identity can be reused, never
// acquisition routing, file coverage, ownership, or permission to download.
export class RecentWorkMatches {
  private readonly rows = new Map<string, { matched: boolean; expires: number }>();
  constructor(private readonly capacity = 50_000, private readonly now = Date.now) {}

  async identify<T, M extends FeedMatch, E extends FeedEntry & {
    result: { infoHash: string | null; sizeBytes: number | null };
  }>(items: T[], entries: E[], adapter: IdentityAdapter<T, M>, match: (subset: E[]) => Promise<M[]>) {
    const keys = items.map(item => fingerprint(adapter, item));
    const matches = items.map(() => new Set<number>());
    const pending: number[] = [];
    const now = this.now();
    const releases = entries.map(({ id, result: r }) => digest([
      "reuse-v1", r.infoHash?.toLowerCase() || id, r.mediaType, r.title, r.provider, r.sizeBytes, r.raw.attr,
    ]));
    // Keep one model batch: omit a release only when every item has an answer.
    for (const [index, release] of releases.entries()) {
      const seen = keys.map(key => this.rows.get(key + release));
      if (seen.some(row => !row || row.expires <= now)) pending.push(index);
      else seen.forEach((row, i) => { if (row!.matched) matches[i].add(index); });
    }
    if (pending.length) {
      const subset = pending.map(index => entries[index]);
      const fresh = await match(subset);
      validateMatches(adapter, items, subset, fresh);
      const positions = new Map(items.map((item, i) => [itemKey(adapter.reference(item)), i]));
      for (const row of fresh) {
        const item = positions.get(itemKey(adapter.reference(row)))!;
        for (const index of row.releaseIndexes) matches[item].add(pending[index]);
      }
      for (const index of pending) {
        for (const [i, key] of keys.entries()) {
          const id = key + releases[index];
          const matched = matches[i].has(index);
          this.rows.delete(id);
          this.rows.set(id, { matched, expires: now + (matched ? 60 : 5) * 60_000 });
          if (this.rows.size > this.capacity) {
            // Avoid restarting a Map iterator for every pair in a full cache.
            let remaining = Math.max(1, Math.floor(this.capacity / 10));
            for (const oldest of this.rows.keys()) {
              this.rows.delete(oldest);
              if (--remaining === 0) break;
            }
          }
        }
      }
    }
    return items.flatMap((item, i) => matches[i].size
      ? [adapter.restore(item, [...matches[i]].sort((a, b) => a - b))] : []);
  }
}
