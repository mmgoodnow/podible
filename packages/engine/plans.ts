import { inputKey } from "./apply";
import { evaluate, has, sameTerms } from "./quality";
import { rate } from "./values/preference";
import type { Binding, File, FileIndex, Slice, Version } from "./values/engine";
import type { Bundle, FileKey, FileReading, Id, ListingReading, Prospect, Terms } from "./values/evidence";

// Compare the library that would result, including items a proposal leaves
// alone. Physical costs break ties between new plans, never between equivalent
// playback and keeping the current version.
export type Plan = {
  coverage: number;
  quality: readonly number[];
  transfers: number;
  bytes: number;
  changes: number;
};
export function comparePlans(a: Plan, b: Plan) {
  if (a.coverage !== b.coverage) return b.coverage - a.coverage;
  return compareQuality(a.quality, b.quality) ||
    a.transfers - b.transfers || a.bytes - b.bytes || a.changes - b.changes;
}

export function compareQuality(a: readonly number[], b: readonly number[]) {
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    const difference = (b[i] ?? 0) - (a[i] ?? 0);
    if (difference) return difference;
  }
  return 0;
}

export type Placement = { item: Id; rank: number; transfers: readonly Id[] };
export function outcome(placements: readonly Placement[], bytes = 0, changes = 0): Plan {
  return {
    coverage: placements.length,
    quality: placements.map(p => p.rank).sort((a, b) => a - b),
    transfers: new Set(placements.flatMap(p => p.transfers)).size,
    bytes, changes,
  };
}

export function playing(s: Slice): Placement[] {
  return s.versions.flatMap(v => {
    if (v.status !== "active" || s.defects.some(d => d.item === v.item && d.version === v.id)) return [];
    const profile = s.policy.profiles.find(p => p.item === v.item)?.profile;
    if (!profile) return [];
    const transfers = members(v).map(m => s.inspections.find(i => i.id === m.inspection)?.transfer ?? m.inspection);
    return [{ item: v.item, rank: rate(profile, [...v.edition, ...v.quality]).rank, transfers }];
  });
}
function members(v: Version) {
  return v.content.kind === "whole" ? v.content.content : v.content.parts.flatMap(p => p.content);
}

type Source = { prospect: Prospect; file?: File; transfers: Id[] };
export type Replacement = { sources: Source[] };

// Technical properties that only a probe can supply may arrive after
// listing interpretation. They cannot contradict an advertised value.
function confirms(s: Slice, advertised: Terms, actual: Terms) {
  return advertised.every(term => has(actual, term)) && actual.every(term =>
    has(advertised, term) || (!advertised.some(t => t[0] === term[0]) &&
      s.catalog.fields.some(f => f.key === term[0] && f.evidence === "observed")));
}

export function failedPreflight(s: Slice, expected: FileKey) {
  return s.intents.some(i => i.action.kind === "add" && i.action.release === expected.release &&
    i.action.access.kind === "read-only" && inputKey(i.action.expected) === inputKey(expected) &&
    s.receipts.some(r => r.intent === i.id && r.result.kind === "invalid" && r.result.reason === "reuse-mismatch"));
}

// A tie can participate only in a complete, compatible result. Validate the
// incumbent provenance before counting physical transfers. Counting files
// would incorrectly reward replacing a multi-file release from one transfer.
export function replacement(s: Slice, row: ListingReading["results"][number], eligible: readonly Id[],
  compatible: (v: Version, prospect: Prospect) => boolean): Replacement | undefined {
  const ids = new Set(row.prospects.map(p => p.item));
  if (!ids.size || ids.size !== row.prospects.length || row.conflicts.length || row.unresolved.length || row.leads.length) return;
  if (ids.size > 1 && !s.catalog.itemSets?.some(set => set.items.length === ids.size &&
    new Set(set.items).size === ids.size && set.items.every(id => ids.has(id)))) return;
  const sources: Source[] = [], before: Placement[] = [], after: Placement[] = [];
  let tied = false;
  for (const prospect of row.prospects) {
    const item = prospect.item;
    const active = s.versions.filter(v => v.item === item && v.status === "active");
    const current = active[0];
    const wanted = s.demands.filter(d => d.item === item && d.state === "wanted");
    if (!eligible.includes(item) || !wanted.length || wanted.some(d => d.pin) || active.length > 1 ||
        prospect.coverage.kind === "unknown") return;
    const coverage = prospect.coverage;
    if (coverage.kind === "parts") {
      // Count each position once. A new release cannot fill a hole with a
      // current file and then claim to supply the entire sequence by itself.
      if (current?.content.kind !== "parts" || coverage.group !== current.content.group ||
          coverage.parts.length !== current.content.parts.length ||
          coverage.parts.some((p, i) => p.position !== i + 1) ||
          (coverage.end.kind === "stated" && coverage.end.total !== coverage.parts.length) ||
          s.extents.some(e => e.item === item && e.group === coverage.group &&
            e.knownThrough > coverage.parts.length)) return;
    }
    const evaluated = evaluate(s, prospect, "identified");
    if (!evaluated?.matched?.some(t => !!t[1].trim() && has(prospect.quality, t))) return;
    after.push({ item, rank: evaluated.rank, transfers: [row.listing] });
    const source: Source = { prospect, transfers: [] };
    sources.push(source);
    if (!current) continue;
    if (s.defects.some(d => d.version === current.id) || !compatible(current, prospect) ||
        !sameTerms(current.edition, prospect.edition)) return;
    const rank = rate(evaluated.profile, [...current.edition, ...current.quality]).rank;
    if (!rank || evaluated.rank < rank) return;
    tied ||= evaluated.rank === rank;
    const prior = members(current);
    for (const member of prior) {
      const inspection = s.inspections.find(i => i.id === member.inspection);
      const file = s.files.find(f => f.id === member.file && f.revision === member.revision);
      if (!inspection?.transfer || !file || !file.pathRef || !Number.isSafeInteger(file.bytes) || file.bytes < 1 ||
          inspection.input.release === row.listing || inputKey(inspection.input) !== inputKey(member.reading.input) ||
          !inspection.bindings.some(b => b.index === member.index && b.file === file.id && b.revision === file.revision) ||
          s.ownership.some(o => o.file === file.id && (o.unresolved || o.writers.length))) return;
      source.transfers.push(inspection.transfer);
      if (prior.length === 1 && member.role === "primary" && confirms(s, prospect.quality, current.quality))
        source.file = file;
    }
    before.push({ item, rank, transfers: source.transfers });
  }
  // An offer that both fills gaps and improves incumbents must reserve all
  // its items together, even when every incumbent would improve on its own.
  if (!before.length || (!tied && before.length === after.length)) return;
  if (comparePlans(outcome(after, 0, after.length), outcome(before)) >= 0) return;
  return { sources };
}

// Validate the complete declaration again at inspection. A sound mapping
// can justify a fresh download even when no local files can supply the bytes.
export function bindPlan(s: Slice, plan: Replacement, files: FileIndex, reading: FileReading) {
  if (reading.unresolved.length || reading.conflicts.length || reading.bundles.length !== plan.sources.length) return;
  const matches: { bundle: Bundle; binding?: Binding }[] = [];
  const used = new Set<number>();
  for (const { prospect, file } of plan.sources) {
    const bundle = reading.bundles.find(b => b.item === prospect.item);
    if (!bundle || !sameTerms(prospect.edition, bundle.edition) || !confirms(s, prospect.quality, bundle.quality) ||
        !evaluate(s, bundle, files.key.stage === "observed" ? "final" : "identified")) return;
    const c = bundle.coverage, expected = prospect.coverage;
    if (c.kind !== expected.kind) return;
    if (c.kind === "parts" && (expected.kind !== "parts" || c.group !== expected.group ||
        c.parts.length !== expected.parts.length || c.parts.some((p,i) => p.position !== i + 1) ||
        (c.end.kind === "stated" && c.end.total !== c.parts.length) ||
        (expected.end.kind === "stated" && c.end.kind !== "stated"))) return;
    const slots = c.kind === "whole" ? [c.content] : c.parts.map(p => p.content);
    const indices = new Set<number>();
    for (const slot of slots) {
      if (slot.length !== 1 || slot[0].role !== "primary" || used.has(slot[0].index)) return;
      indices.add(slot[0].index);
    }
    for (const index of indices) {
      if (!files.members.some(m => m.index === index && m.bytes > 0)) return;
      used.add(index);
    }
    const index = slots[0]![0].index;
    const member = files.members.find(m => m.index === index)!;
    matches.push({ bundle, binding: indices.size === 1 && file && file.bytes === member.bytes ?
      {index, file:file.id, revision:file.revision} : undefined });
  }
  if (used.size !== files.members.length) return;
  const bindings = matches.flatMap(m => m.binding ? [m.binding] : []).sort((a,b) => a.index - b.index);
  const reuse = bindings.length === matches.length && new Set(bindings.map(b => b.file)).size === bindings.length;
  return { bundles: matches.map(m => m.bundle), reuse: reuse ? bindings : undefined };
}

type CoverageOption = { release: Id; positions: number[]; bytes: number };
const stable = (a: string, b: string) => a < b ? -1 : a > b ? 1 : 0;

// Expand the next missing position, keeping a bounded number of distinct
// covers at each depth. The first complete depth uses the fewest transfers
// among the retained alternatives. Later evidence can change the plan.
export function cover(held: ReadonlyMap<number, unknown>, through: number, first: CoverageOption,
  alternatives: readonly CoverageOption[], limit: number) {
  type Path = { positions: Set<number>; releases: Id[]; bytes: number };
  const extend = (path: Path, next: CoverageOption): Path => ({
    positions: new Set([...path.positions, ...next.positions]),
    releases: [...path.releases, next.release],
    bytes: path.bytes + next.bytes,
  });
  const paths = (a: Path, b: Path) => b.positions.size - a.positions.size || a.bytes - b.bytes ||
    stable(JSON.stringify(a.releases), JSON.stringify(b.releases));
  let frontier = [extend({ positions:new Set(held.keys()), releases:[], bytes:0 }, first)];
  while (frontier.length) {
    const best = frontier[0]!;
    if (best.positions.size === through) return best.releases;
    const distinct = new Map<string, Path>();
    for (const path of frontier) {
      let gap = 1;
      while (path.positions.has(gap)) gap++;
      for (const option of alternatives) {
        if (!option.positions.includes(gap)) continue;
        const next = extend(path, option);
        const key = [...next.positions].sort((a,b) => a-b).join();
        const prior = distinct.get(key);
        if (!prior || paths(next, prior) < 0) distinct.set(key, next);
      }
    }
    frontier = [...distinct.values()].sort(paths).slice(0, limit);
  }
}

// A candidate locks only the items it would actually change. Complete the
// remaining independent items from the same evidence before comparing the
// result against a pack. Shared releases are charged only once.
export type Proposal = { release: Id; proposed: Placement[]; indivisible: boolean };
export function projectedPlans<T extends Proposal>(options: T[], active: Placement[], costs: Map<Id, number>,
  limit: number) {
  const byItem = new Map<Id,T[]>();
  for (const option of options) for (const slot of option.proposed) {
    const alternatives = byItem.get(slot.item) ?? [];
    alternatives.push(option);
    byItem.set(slot.item, alternatives);
  }
  const items = [...byItem.keys()].sort(stable);
  function project(proposed: Placement[]) {
    const keep = active.filter(a => !proposed.some(p => p.item === a.item));
    const transfers = new Set(proposed.flatMap(v => v.transfers));
    const bytes = [...transfers].reduce((n,id) => n + (costs.get(id) ?? 0), 0);
    return { proposed, plan: outcome([...keep, ...proposed], bytes, proposed.length),
      key: JSON.stringify([...transfers].sort(stable)) };
  }
  return options.map(first => {
    // A fragment with no complete outcome must not take credit for a
    // separate option that could have completed the same item without it.
    if (!first.proposed.length) return { ...first, outcome: outcome(active, costs.get(first.release), 1) };
    let frontier = [project(first.proposed)];
    for (const item of items) {
      const next = frontier.flatMap(path => {
        if (path.proposed.some(p => p.item === item)) return [path];
        const additions = byItem.get(item)!.flatMap(other => {
          const added = other.proposed.filter(p => !path.proposed.some(v => v.item === p.item));
          if (other.indivisible && added.length !== other.proposed.length) return [];
          return [project([...path.proposed, ...added])];
        });
        return additions.length ? additions : [path];
      });
      frontier = next.sort((a,b) => comparePlans(a.plan,b.plan) || stable(a.key,b.key)).slice(0, limit);
    }
    return { ...first, outcome: frontier[0]!.plan };
  });
}
