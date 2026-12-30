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
