import { createHash } from "node:crypto";
import { z } from "zod";

const id = z.number().int().positive();
export const feedBatch = z.object({
  releaseIds: z.array(id).min(1).max(100),
  shareIdentity: z.literal(1).optional(),
}).strict();

// A receipt is scoped to one ordered inbox batch. Missing keys mean unknown;
// an empty array means this target was checked and had no plausible matches.
export const identityReceipt = z.object({
  evidence: z.string(),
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

export type FeedMatch = { releaseIndexes: number[]; reason: string };
export type IdentityAdapter<T, M extends FeedMatch> = {
  reference: (work: T | M) => { media: string; id: number };
  fields: (target: T) => unknown;
  restore: (target: T, releaseIndexes: number[]) => M;
};

const workId = ({ media, id }: { media: string; id: number }) => media + ":" + id;
function fingerprint<T, M extends FeedMatch>(adapter: IdentityAdapter<T, M>, target: T) {
  return digest([workId(adapter.reference(target)), adapter.fields(target)]);
}

export function validateMatches<T, M extends FeedMatch>(
  adapter: IdentityAdapter<T, M>, targets: T[], entries: FeedEntry[], matches: M[],
) {
  const allowed = new Set(targets.map(target => workId(adapter.reference(target))));
  for (const match of matches) {
    const ref = adapter.reference(match);
    if (!allowed.has(workId(ref)) || !match.releaseIndexes.length ||
        match.releaseIndexes.some(i => !Number.isInteger(i) || entries[i]?.result.mediaType !== ref.media) ||
        typeof match.reason !== "string" || !match.reason.trim())
      throw new Error("Feed matcher returned an unknown scope/release or missing evidence");
  }
}

export function identityByTarget<T, M extends FeedMatch>(
  adapter: IdentityAdapter<T, M>, targets: T[], entries: FeedEntry[], matches: M[],
) {
  const keys = new Map(targets.map(t => [workId(adapter.reference(t)), fingerprint(adapter, t)]));
  const byTarget: IdentityReceipt["byTarget"] = {};
  for (const key of keys.values()) byTarget[key] = [];
  for (const match of matches) {
    const key = keys.get(workId(adapter.reference(match)))!;
    byTarget[key] = [...new Set([...byTarget[key], ...match.releaseIndexes.map(i => entries[i].id)])];
  }
  return byTarget;
}

export async function matchUnidentified<T, M extends FeedMatch>(
  targets: T[], adapter: IdentityAdapter<T, M>, receipt: IdentityReceipt | undefined,
  entries: FeedEntry[], match: (pending: T[]) => Promise<M[]>,
) {
  const pending: T[] = [];
  const known: M[] = [];
  for (const target of targets) {
    const ids = receipt?.byTarget[fingerprint(adapter, target)];
    if (!ids) pending.push(target);
    else if (ids.length) {
      const releaseIndexes = ids.map(id => entries.findIndex(entry => entry.id === id));
      if (releaseIndexes.includes(-1)) throw new Error("Identity receipt refers to another batch");
      known.push(adapter.restore(target, releaseIndexes));
    }
  }
  if (!pending.length) return known;
  const fresh = await match(pending);
  validateMatches(adapter, pending, entries, fresh);
  return [...fresh, ...known];
}
