import { expect, test } from "bun:test";
import { comparePlans, outcome } from "../../packages/engine/plans";
import type { Slice } from "@podible/engine/values/engine";
import type { Some, Terms } from "@podible/engine/values/evidence";
import { drive, initial, isPublish, many, type Offer } from "../fixtures/lifecycle-driver";

// The holdout family supplies only ordinary catalog facts and readings.
// Its release names deliberately sort in the opposite order to its tiers.
const tiers = ["studio", "retail", "broadcast"] as const;
type Tier = typeof tiers[number];
const quality = (tier: Tier): Terms => [["encoding", tier]];
const set = ["north", "east", "west"] as const;

function library(items: Some<string> = ["item"]) {
  const state = initial(items);
  state.policy.profiles = items.map(item => ({ item, profile: {
    tiers: tiers.map(quality), prefer: [], exclude: [],
  } }));
  if (items.length > 1) state.catalog.itemSets = [{ id: "collection", items }];
  return state;
}

function offer(id: string, tier: Tier, items: Some<string> = ["item"]): Offer {
  return { id, separate: items.length > 1,
    contributions: many(items.map(item => ({ item, language: "en", quality: quality(tier) }))) };
}

// A later acquisition sees verified library facts but no search results,
// effects, decisions or pending grants from the earlier acquisition.
function after(state: Slice, { s, ready }: ReturnType<typeof drive>): Slice {
  return { ...state, versions: ready, inspections: s.inspections, files: s.files, extents: s.extents };
}

function assignments(state: Slice, releases: Offer[]) {
  const claims = state.catalog.items.map(({ id }) => ({ item: id, owners: [] }));
  const routed = drive({ ...state, claims }, releases, "feed", "arrival");
  return (routed.s.assignments ?? []).map(row => row.item).sort();
}

function permutations<T>(list: T[]): T[][] {
  if (!list.length) return [[]];
  return list.flatMap((value, i) =>
    permutations(list.filter((_, index) => index !== i)).map(rest => [value, ...rest]));
}

test("all orderings and intermediate upgrades converge on the same absolute tier", () => {
  const options = [offer("a", "broadcast"), offer("b", "retail"), offer("c", "studio")];
  for (const rows of permutations(options)) {
    const together = drive(library(), rows);
    expect(together.adds).toEqual(["c"]);
    // Exercise every way the three discoveries can be split across pages.
    for (const pages of [rows.map(row => [row]), [rows.slice(0, 2), rows.slice(2)], [rows.slice(0, 1), rows.slice(1)]]) {
      let state = library();
      let held = -1;
      for (const page of pages) {
        const rank = Math.max(...page.map(row => options.indexOf(row)));
        const changes = rank > held;
        expect(assignments(state, page)).toEqual(changes ? ["item"] : []);
        const result = drive(state, page, "arrival-" + page[0]!.id);
        expect(result.adds).toEqual(changes ? [options[rank]!.id] : []);
        if (!changes) expect(result.ready).toEqual([...state.versions]);
        held = Math.max(held, rank);
        state = after(state, result);
      }
      expect(state.versions[0]!.quality).toEqual(together.ready[0]!.quality);
      expect(state.versions[0]!.content).toEqual(together.ready[0]!.content);
    }
  }
});

test("a fresh tie prefers fewer bytes then a stable release, but equivalent incumbents stay put", () => {
  const a = offer("a", "retail"), b = offer("b", "retail");
  const larger = { ...offer("0", "retail"), memberBytes: 8 };
  for (const rows of permutations([a, b, larger])) expect(drive(library(), rows).adds).toEqual(["a"]);
  const old = after(library(), drive(library(), [larger]));
  expect(assignments(old, [a, b])).toEqual([]);
  const kept = drive(old, [a, b], "late");
  expect(kept.adds).toEqual([]);
  expect(kept.ready).toEqual([...old.versions]);
  expect(kept.actions.some(isPublish)).toBe(false);
});

test("ordered properties distinguish variants within a tier without crossing tier boundaries", () => {
  const base = library();
  const prefer: Terms = [["mix", "clean"], ["cues", "named"], ["notes", "full"]];
  base.policy.profiles[0]!.profile.prefer = prefer;
  base.catalog.fields = [...base.catalog.fields, ...prefer.map(([key]) => ({
    key, values: "name" as const, evidence: "either" as const, use: ["quality"] as const,
  }))];
  const variant = (id: string, tier: Tier, properties: Terms) => {
    const release = offer(id, tier);
    release.contributions[0].quality = [...quality(tier), ...properties];
    return release;
  };
  const clean = variant("z", "retail", [prefer[0]!]);
  const annotated = variant("a", "retail", prefer.slice(1));
  const lower = variant("b", "broadcast", prefer);
  for (const rows of permutations([clean, annotated, lower]))
    expect(drive(base, rows).adds).toEqual([clean.id]);
  const old = after(base, drive(base, [annotated]));
  const upgraded = drive(old, [clean], "clean");
  expect(upgraded.adds).toEqual([clean.id]);
  const next = after(base, upgraded);
  const equal = variant("another", "retail", [["mix", "clean"], ["notes", "abridged"]]);
  expect(assignments(next, [equal, annotated, lower])).toEqual([]);
  expect(drive(next, [equal, annotated, lower], "tie").ready).toEqual(upgraded.ready);
  expect(drive(next, [offer("plain", "studio")], "higher").adds).toEqual(["plain"]);
});

const singles = set.map(item => offer("one-" + item, "retail", [item]));
const pack = { ...offer("bundle", "retail", set), memberBytes: 2 };

test("a fresh search prefers three superior items to one lower-tier group with identical coverage", () => {
  const superior = set.map(item => offer("studio-" + item, "studio", [item]));
  const expected = superior.map(row => row.id).sort();
  for (const rows of permutations([pack, ...superior])) {
    const selected = drive(library(set), rows);
    expect([...selected.adds].sort()).toEqual(expected);
    expect(selected.ready).toHaveLength(set.length);
    for (const version of selected.ready) expect(version.quality).toEqual(quality("studio"));
  }
});

test("a complete group wins over the last missing item, including when it arrives later", () => {
  const base = library(set);
  const partial = after(base, drive(base, singles.slice(0, 2)));
  expect(partial.versions).toHaveLength(2);
  const last = singles[2]!;
  for (const rows of permutations([last, pack])) {
    expect(assignments(partial, rows)).toEqual([...set].sort());
    const together = drive(partial, rows, "together");
    expect(together.adds).toEqual([pack.id]);
    expect(together.ready).toHaveLength(3);
    expect(together.actions.filter(isPublish)).toHaveLength(3);
  }
  expect(assignments(partial, [last])).toEqual(["west"]);
  const immediate = drive(partial, [last], "last");
  expect(immediate.adds).toEqual([last.id]);
  const complete = after(base, immediate);
  expect(assignments(complete, [pack])).toEqual([...set].sort());
  const later = drive(complete, [pack], "bundle");
  expect(later.adds).toEqual([pack.id]);
  // Different file sizes rule out verified reuse. A real download is worthwhile.
  expect(later.actions.find(action => action.kind === "add")?.access.kind).toBe("isolated-writes");
  expect(later.actions.filter(isPublish)).toHaveLength(3);
  expect(later.s.notices).toEqual([]);
  const consolidated = after(base, later);
  const other = { ...pack, id: "another" };
  expect(assignments(consolidated, [other])).toEqual([]);
  expect(drive(consolidated, [other], "again").adds).toEqual([]);
});

test("an intermediate single upgrade and a direct upgrade converge on the same better group", () => {
  const base = library(set);
  const first = after(base, drive(base, [pack]));
  const improved = offer("better", "studio", ["east"]);
  const all = offer("new-group", "studio", set);
  const contents = (result: ReturnType<typeof drive>) =>
    Object.fromEntries(result.ready.map(v => [v.item, v.content]));
  const direct = drive(first, [all], "direct");
  expect(direct.adds).toEqual([all.id]);
  expect(direct.actions.filter(isPublish)).toHaveLength(3);
  for (const rows of permutations([improved, all])) {
    const together = drive(first, rows, "together");
    expect(together.adds).toEqual([all.id]);
    expect(contents(together)).toEqual(contents(direct));
  }
  const interim = drive(first, [improved], "single");
  expect(interim.adds).toEqual([improved.id]);
  expect(interim.actions.filter(isPublish)).toHaveLength(1);
  const mixed = after(base, interim);
  const tied = { ...pack, id: "same-as-before" };
  expect(assignments(mixed, [tied])).toEqual([]);
  expect(drive(mixed, [tied], "inferior").ready).toEqual(interim.ready);
  expect(assignments(mixed, [all])).toEqual([...set].sort());
  const later = drive(mixed, [all], "later");
  expect(later.adds).toEqual([all.id]);
  expect(contents(later)).toEqual(contents(direct));
  expect(assignments(after(base, later), [improved])).toEqual([]);
});

test("every arrival order of a standard group, better single and better group ends on one better transfer", () => {
  const base = library(set);
  const start = after(base, drive(base, singles));
  const single = offer("studio-east", "studio", ["east"]);
  const best = offer("studio-all", "studio", set);
  const expected = drive(start, [best], "direct");
  const selected = (state: Slice) => Object.fromEntries(state.versions.map(v => [v.item, v.content]));
  const final = after(base, expected);
  expect(expected.adds).toEqual([best.id]);
  expect(final.versions).toHaveLength(3);
  for (const rows of permutations([pack, single, best])) {
    const together = drive(start, rows, "together");
    expect(together.adds).toEqual([best.id]);
    expect(selected(after(base, together))).toEqual(selected(final));
    let state = start;
    const adds: string[] = [];
    for (const row of rows) {
      if (!assignments(state, [row]).length) continue;
      const next = drive(state, [row], "incoming-" + row.id);
      adds.push(...next.adds);
      state = after(base, next);
    }
    expect(adds.at(-1)).toBe(best.id);
    expect(selected(state)).toEqual(selected(final));
    expect(assignments(state, rows)).toEqual([]);
  }
});

test("all 720 feed orders converge even when the best group arrives before the last item", () => {
  const base = library(set);
  const better = offer("studio-east", "studio", ["east"]);
  const best = offer("studio-all", "studio", set);
  const selected = (state: Slice) => Object.fromEntries(state.versions.map(v => [v.item, v.content]));
  const expected = selected(after(base, drive(base, [best], "direct")));
  expect(Object.keys(expected).sort()).toEqual([...set].sort());
  let complete = 0, awaitingPack = 0;
  // Share each prefix of the six releases. Later events inherit only
  // the verified library, and each acquisition gets only its assigned items.
  function visit(state: Slice, remaining: Offer[]) {
    if (!remaining.length) {
      complete++;
      expect(selected(state)).toEqual(expected);
      return;
    }
    if (remaining.length === 1 && remaining[0] === best) {
      awaitingPack++;
      expect(state.versions).toHaveLength(set.length);
      for (const v of state.versions)
        expect(v.quality).toEqual(quality(v.item === "east" ? "studio" : "retail"));
    }
    for (const row of remaining) {
      const named = assignments(state, [row]);
      let next = state;
      if (named.length) {
        const reserved = { ...state, demands: state.demands.filter(d => named.includes(d.item)) };
        const result = drive(reserved, [row], "incoming-" + row.id);
        if (row === best) expect(result.adds).toEqual([best.id]);
        next = after(base, result);
      }
      visit(next, remaining.filter(other => other !== row));
    }
  }
  visit(base, [...singles, pack, better, best]);
  expect(complete).toBe(720);
  expect(awaitingPack).toBe(120);
}, 30_000);

test("a complete group never trades away an item's quality, identity or pin for fewer transfers", () => {
  const base = library(set);
  const held = after(base, drive(base, singles));
  const reduced = structuredClone(pack);
  reduced.contributions[1]!.quality = quality("broadcast");
  const different = structuredClone(pack);
  different.contributions[1]!.language = "de";
  const pinned = { ...held, demands: held.demands.map(d => d.item === "east" ?
    { ...d, pin: { kind: "release" as const, id: "one-east" } } : d) };
  for (const [state, incoming] of [[held, reduced], [held, different], [pinned, pack]] as const) {
    expect(assignments(state, [incoming])).toEqual([]);
    const result = drive(state, [incoming], "unsafe");
    expect(result.adds).toEqual([]);
    expect(result.ready).toEqual([...held.versions]);
  }
});

function part(id: string, positions: Some<number>, tier: Tier): Offer {
  return { id, contributions: [{ item: "item", language: "en", quality: quality(tier),
    group: "sequence", end: 3, positions }] };
}

test("overlapping multipart options yield one complete higher tier without duplicate positions", () => {
  const old = after(library(), drive(library(), [offer("old", "broadcast")]));
  const left = part("left", [1, 2], "studio"), right = part("right", [2, 3], "studio");
  const last = part("last", [3], "studio"), intermediate = offer("middle", "retail");
  for (const rows of permutations([left, right, last, intermediate])) {
    const next = drive(old, rows, "overlap");
    expect(next.adds).toEqual(["left", "last"]);
    expect(next.ready[0]!.quality).toEqual(quality("studio"));
    expect(next.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["left", "last"]]);
  }
});

test("a complete two-transfer sequence outranks a cheaper three-transfer sequence", () => {
  const joined = { ...part("joined", [1, 2], "retail"), memberBytes: 9 };
  const tail = { ...part("tail", [3], "retail"), memberBytes: 5 };
  const one = part("tiny-a", [1], "retail"), two = part("tiny-b", [2], "retail");
  for (const rows of permutations([joined, tail, one, two])) {
    const next = drive(library(), rows);
    expect([...next.adds].sort()).toEqual([joined.id, tail.id]);
    expect(next.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([[joined.id, tail.id]]);
  }
});

test("a single whole release consolidates equivalent parts but cannot erase a known gap", () => {
  const parts = [1, 2, 3].map(n => part("segment-" + n, [n], "retail"));
  const previous = drive(library(), parts);
  expect(previous.adds).toHaveLength(3);
  const state = after(library(), previous);
  const one = offer("together", "retail");
  const singleSource = after(library(), drive(library(), [part("all-parts", [1, 2, 3], "retail")]));
  expect(singleSource.versions[0]!.content.kind).toBe("parts");
  expect(assignments(singleSource, [one])).toEqual([]);
  expect(drive(singleSource, [one], "no-benefit").adds).toEqual([]);
  expect(assignments(state, [one])).toEqual(["item"]);
  const upgraded = drive(state, [one], "compact");
  expect(upgraded.adds).toEqual([one.id]);
  expect(upgraded.ready[0]!.content.kind).toBe("whole");
  expect(upgraded.s.notices).toEqual([]);
  const complete = after(state, upgraded);
  expect(assignments(complete, parts)).toEqual([]);
  expect(drive(complete, parts, "again").adds).toEqual([]);
  // An open sequence with positions 1–3 cannot discard the later evidence
  // for position 5 even when a listing describes itself as a whole copy.
  const open = (n: number) => {
    const row = part("open-" + n, [n], "retail");
    delete row.contributions[0].end;
    return row;
  };
  const prefix = after(library(), drive(library(), [open(1), open(2), open(3)]));
  const gap = after(prefix, drive(prefix, [open(5)], "later"));
  expect(gap.extents.some(e => e.knownThrough === 5)).toBe(true);
  expect(assignments(gap, [one])).toEqual([]);
  expect(drive(gap, [one], "gap").ready).toEqual([...prefix.versions]);
});

test("one release covering all positions replaces separate equivalent transfers without borrowing an old part", () => {
  const parts = [1, 2, 3].map(n => part("original-" + n, [n], "retail"));
  const base = library();
  const old = after(base, drive(base, parts));
  const complete = part("complete", [1, 2, 3], "retail");
  const missing = part("missing-middle", [1, 3], "retail");
  expect(assignments(old, [complete])).toEqual(["item"]);
  const consolidated = drive(old, [complete], "complete");
  expect(consolidated.adds).toEqual([complete.id]);
  const content = consolidated.ready[0]!.content;
  if (content.kind !== "parts") throw Error("Expected the verified sequence");
  expect(content.parts.map(p => [p.position, p.content[0].file])).toEqual([
    [1, complete.id], [2, complete.id], [3, complete.id],
  ]);
  expect(consolidated.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([[complete.id]]);
  const held = after(base, consolidated);
  const mirror = { ...complete, id: "mirror" };
  expect(assignments(held, [mirror])).toEqual([]);
  expect(drive(held, [mirror], "tie").adds).toEqual([]);
  expect(assignments(old, [missing])).toEqual([]);
  for (const incoming of [missing, { ...complete, declared: missing.contributions },
    { ...complete, observed: missing.contributions }]) {
    const kept = drive(old, [incoming], "gap");
    expect(kept.ready).toEqual([...old.versions]);
    expect(kept.actions.some(isPublish)).toBe(false);
    expect(kept.adds).toEqual(incoming.observed ? [complete.id] : []);
  }
});

test("complete plan ordering is transitive and independent of the order of item evidence", () => {
  const plans = [];
  for (const rank of [1, 2, 3]) {
    const first = { item: "first", rank, transfers: ["a"] };
    plans.push(outcome([first]));
    for (const other of [1, 2, 3]) for (const transfer of ["a", "b"]) {
      const second = { item: "second", rank: other, transfers: [transfer] };
      for (const [bytes, changes] of [[0, 0], [0, 1], [20, 1]] as const) {
        const plan = outcome([first, second], bytes, changes);
        expect(outcome([second, first], bytes, changes)).toEqual(plan);
        plans.push(plan);
      }
    }
  }
  for (const a of plans) for (const b of plans) {
    expect(Math.sign(comparePlans(a, b)) + Math.sign(comparePlans(b, a))).toBe(0);
    if (comparePlans(a, b) > 0) continue;
    for (const c of plans) {
      if (comparePlans(b, c) <= 0 && comparePlans(a, c) > 0)
        throw Error("Non-transitive preference " + JSON.stringify([a, b, c]));
    }
  }
});
