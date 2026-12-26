// Item associations are the entire surface of the reader visible to matching.
// A lead or a conflict may be relevant even when no prospect supplies the item.
type Reference = { item: string };
type Associations = {
  results: readonly {
    prospects: readonly Reference[];
    leads: readonly Reference[];
    unresolved: readonly { alternatives: readonly Reference[] }[];
    conflicts: readonly { item?: string }[];
  }[];
};

export function mentionedItems(reading: Associations): ReadonlySet<string> {
  const items = new Set<string>();
  for (const row of reading.results) {
    for (const candidate of row.prospects) items.add(candidate.item);
    for (const lead of row.leads) items.add(lead.item);
    for (const issue of row.unresolved) for (const alternative of issue.alternatives) items.add(alternative.item);
    for (const conflict of row.conflicts) if (conflict.item) items.add(conflict.item);
  }
  return items;
}
