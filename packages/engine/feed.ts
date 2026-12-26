import { itemKey, type LibraryItemRef } from "./item";
import { allocateItems } from "./demand";

// Reserve overlapping claims before grouping the remainder. Exclusive alternatives
// compete for a single dispatch and must each keep their complete roster.
export function feedBatches<R, E extends { id: number|string }>(
  requests: { owner: R; ids: E["id"][] }[], members: E[], exclusive: boolean, group: (items: E[]) => E[][],
) {
  const reserved: { job: R; items: E["id"][] }[] = [];
  return requests.flatMap(({ owner, ids }) => {
    const { needed } = allocateItems(ids, reserved);
    const wanted = new Set(needed);
    const selected = members.filter(member => wanted.has(member.id));
    if (!selected.length) return [];
    if (!exclusive) reserved.push({ job: owner, items: needed });
    return (exclusive ? [selected] : group(selected)).map(items => ({ owner, items, ids: items.map<E["id"]>(item => item.id) }));
  });
}

export type FeedMatch = { releaseIndexes: number[]; reason: string; reuseOnly?: boolean };

type FeedRelease = { result: { mediaType: string } };
export function validateMatches<T, M extends FeedMatch>(
  adapter: { reference(item: T | M): LibraryItemRef }, items: T[], entries: FeedRelease[], matches: M[],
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

type Gap = "history-exhausted" | "pagination-unsupported" | "repeated-page" | "page-budget-exhausted";

// No partial result escapes a failed page. A bounded history miss, unlike
// provider failure, commits the observed releases with explicit gap evidence.
export async function pollFeed<T>(anchors: Set<string>, pagination: boolean | undefined,
  key: (row: T) => string,
  read: (offset: number, limit: number) => Promise<{ results: T[]; count: number; total: number | null }>) {
  const pageSize = 100 as const, pageBudget = 10 as const;
  const results: T[] = [], keys: string[] = [];
  const heads = new Set<string>();
  let offset = 0;
  for (let pagesFetched = 1; ; pagesFetched++) {
    const page = await read(offset, pageSize);
    const ids = page.results.map(key);
    keys.push(...ids);
    results.push(...page.results);
    if (!anchors.size || ids.some(id => anchors.has(id))) return { results, keys, gap: null };
    offset += page.count;
    const exhausted = !page.count || (page.total === null ? page.count < pageSize : offset >= page.total);
    const reason: Gap | null = exhausted ? "history-exhausted"
      : pagination === false ? "pagination-unsupported"
      : heads.has(ids[0]) ? "repeated-page"
      : pagesFetched === pageBudget ? "page-budget-exhausted" : null;
    if (reason) return { results, keys, gap: {
      reason, pagesFetched, resultsFetched: results.length, distinctResults: new Set(keys).size,
      anchorsExpected: anchors.size, pageSize, pageBudget, supportsPagination: pagination ?? null, reportedTotal: page.total,
    } };
    if (ids[0]) heads.add(ids[0]);
  }
}
