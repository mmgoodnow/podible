import { inputKey } from "./apply";
import type { Admission, Attempt, Playable, SequenceExtent, Slice, VerifiedMember, Version } from "./values/engine";
import type { Bundle, Coverage, Description, End, FileReading, Id, ListingReading, Member, Profile, Prospect, Some, Term, Terms } from "./values/evidence";

function has(terms: Terms, [field, value]: Term) {
  return terms.some(t => t[0] === field && t[1] === value);
}

// A preferred property can break a tie within a tier but never outrank the next tier.
function score(profile: Profile, terms: Terms) {
  const tier = profile.tiers.findIndex(row => row.every(t => has(terms, t)));
  const preferences = profile.prefer.filter(t => has(terms, t)).length;
  return (tier === -1 ? 0 : profile.tiers.length - tier) * (profile.prefer.length + 1) + preferences;
}

type Evaluation = Pick<Slice, "catalog" | "policy" | "versions">;

// A join field which also identifies the item must be established on both
// sides of a substitution. Joining additional positions can tolerate a missing
// label, but replacing the existing files cannot use absence as agreement.
function replacementIdentity(s: Evaluation, previous: Version, claim: Bundle | Prospect) {
  if (claim.coverage.kind === "parts" && claim.coverage.end.kind !== "stated") return false;
  const required = s.catalog.fields.filter(f => f.use.includes("identity") && f.use.includes("join"));
  if (!required.length) return true;
  const before = previous.edition, after = claim.edition;
  if (!before.every(t => has(after, t)) || !after.every(t => has(before, t))) return false;
  return required.every(field => {
    const matches = after.filter(t => t[0] === field.key);
    return matches.length === 1 && !!matches[0]![1].trim() &&
      previous.edition.filter(t => t[0] === field.key).length === 1 &&
      (field.evidence !== "observed" || has(claim.observed, matches[0]!));
  });
}

export function grade(s: Evaluation, claim: Bundle | Prospect, final = false): number | undefined {
  const item = s.catalog.items.find(i => i.id === claim.item);
  const profile = s.policy.profiles.find(p => p.item === claim.item)?.profile;
  if (!item || !profile) return;
  const terms = [...claim.edition, ...claim.quality];
  if (profile.exclude.some(t => has(terms, t))) return;
  for (const term of item.identity) {
    if (claim.edition.some(t => t[0] === term[0] && t[1] !== term[1])) return;
    const observed = s.catalog.fields.some(f => f.key === term[0] && f.evidence === "observed");
    if (final && !has(observed ? claim.observed : terms, term)) return;
  }
  const rank = score(profile, terms);
  const previous = s.versions.find(v => v.item === item.id && v.status === "active");
  if (previous?.content.kind === "parts") {
    if (claim.coverage.kind !== "parts" || previous.content.group !== claim.coverage.group ||
        !sameEdition(s, previous, claim)) return;
    return rank;
  }
  if (previous) {
    if (!replacementIdentity(s, previous, claim)) return;
    const current = score(profile, [...previous.edition, ...previous.quality]);
    if (!current || rank <= current || rank - current < profile.minimumGain) return;
  }
  return rank;
}

export function permitted(s: Slice, release: Id, bytes?: number): Admission | undefined {
  const admission = s.admissions.find(a => a.release === release);
  if (admission?.approval !== "granted") return;
  const device = s.devices.find(d => d.device === admission.placement.device);
  const need = Math.max(bytes ?? 0, admission.reserveBytes ?? 0);
  // Distinct open transfers may share a device. Reserve the incomplete
  // members until their individual polls show completion. A double episode
  // is one transfer even when it has several item claims.
  let outstanding = 0;
  for (const transfer of s.transfers) {
    if (transfer.placement.device !== admission.placement.device || transfer.release === release ||
        transfer.state === "absent" || transfer.state === "seeding") continue;
    const declared = fileReading(s, transfer.release, "declared");
    if (!declared) return;
    for (const member of declared.files.members)
      if (!transfer.members.some(m => m.index === member.index && m.complete)) outstanding += member.bytes;
  }
  // A feed might omit size. Permit inspection with space available, then use
  // the complete declared byte count for the transfer admission.
  if (!device?.online || device.availableBytes === undefined || device.availableBytes <= device.reservedBytes + outstanding ||
      (bytes !== undefined && bytes <= 0) ||
      need > device.availableBytes - device.reservedBytes - outstanding) return;
  return admission;
}

export function compareId(a: Id, b: Id) { return a < b ? -1 : a > b ? 1 : 0; }

export function bestClaim<T extends Prospect | Bundle>(s: Evaluation, claims: readonly T[], item: Id, final = false) {
  return claims.flatMap(claim => {
    if (claim.item !== item || claim.coverage.kind === "unknown") return [];
    const rank = grade(s, claim, final);
    return rank === undefined ? [] : [{ claim, rank }];
  }).sort((a, b) => b.rank - a.rank || compareId(a.claim.id, b.claim.id))[0];
}

// Recheck every live pin as the evidence changes. A listing cannot authorize
// a different edition in the file list. One claimant cannot override another.
function permitsChoice(s: Slice, release: Id, claim: Description) {
  return s.demands.every(({state, item, pin}) => {
    if (state !== "wanted" || item !== claim.item || !pin) return true;
    if (pin.kind === "release") return pin.id === release;
    const editions = claim.edition.filter(([key]) => key === "edition");
    return editions.length === 1 && editions[0]![1] === pin.id;
  });
}

// The reason for opening or waking work must be a contribution the same
// item could actually use during selection. Admission is checked separately
// once the physical resource and placement are known.
export function contribution(s: Slice, row: ListingReading["results"][number], item: Id) {
  if (row.conflicts.some(c => !c.item || c.item === item)) return;
  const choice = bestClaim(s, row.prospects, item);
  if (!choice || !permitsChoice(s, row.listing, choice.claim)) return;
  return choice.claim;
}

export function fileReading(s: Slice, release: Id, stage: "declared" | "observed") {
  const files = s.fileLists.find(r => r.key.release === release && r.key.stage === stage);
  if (!files || files.key.catalog !== s.catalog.revision) return;
  const reading = s.readings.find((r): r is FileReading => "bundles" in r &&
    r.key.assistance.kind === "off" && inputKey(r.key.input) === inputKey(files.key));
  return { files, reading };
}

function sameEdition(s: Evaluation, a: Pick<Version, "edition" | "quality">, b: Pick<Description, "edition" | "quality">) {
  const left = [...a.edition, ...a.quality], right = [...b.edition, ...b.quality];
  return s.catalog.fields.filter(f => f.use.includes("join")).every(f => {
    const before = left.filter(t => t[0] === f.key), after = right.filter(t => t[0] === f.key);
    return !before.length || !after.length ||
      (before.every(t => has(after, t)) && after.every(t => has(before, t)));
  });
}
function joinKey(s: Slice, a: Pick<Version, "edition" | "quality">) {
  const fields = s.catalog.fields.filter(f => f.use.includes("join")).map(f => f.key);
  return JSON.stringify(a.quality.filter(t => fields.includes(t[0]))
    .map(t => JSON.stringify(t)).sort());
}

function contents(bundle: Bundle): readonly Member[] {
  const coverage = bundle.coverage;
  return coverage.kind === "whole" ? coverage.content : coverage.parts.flatMap(p => p.content);
}

export function compatibleBundles(reading: FileReading, item: Id) {
  return reading.bundles.filter(bundle => bundle.item === item && contents(bundle).every(member =>
    !reading.conflicts.some(c => (!c.item || c.item === item) && c.indices.includes(member.index))));
}

function compatibleClaim(s: Slice, before: Prospect | Bundle, after: Bundle) {
  const a = before.coverage, b = after.coverage;
  if (a.kind !== "parts" || b.kind !== "parts") return a.kind === b.kind;
  return a.group === b.group && sameEdition(s, before, after) &&
    !(a.end.kind === "stated" && b.end.kind === "stated" && a.end.total !== b.end.total) &&
    a.parts.some(p => b.parts.some(q => q.position === p.position));
}

export function validDeclared(s: Slice, { release, item, candidate }: Attempt) {
  const declared = fileReading(s, release, "declared");
  if (!declared?.reading) return [];
  let expected: Prospect | Bundle | undefined;
  if (candidate.kind === "prospect") {
    const reading = s.readings.find((r): r is ListingReading => "results" in r &&
      inputKey(r.key.input) === inputKey(candidate.key.input) && r.key.assistance.kind === "off");
    expected = reading?.results.find(row => row.listing === release)?.prospects.find(row => row.id === candidate.prospect);
  } else {
    expected = declared.reading.bundles.find(b => b.id === candidate.bundle);
  }
  if (!expected || expected.item !== item) return [];
  return compatibleBundles(declared.reading, item).filter(b => {
    const members = contents(b);
    const covered = candidate.kind === "prospect" ? compatibleClaim(s, expected, b) :
      expected.coverage.kind === "whole" ? b.id === expected.id :
      b.coverage.kind === "parts" && expected.coverage.kind === "parts" && b.coverage.group === expected.coverage.group &&
        sameEdition(s, expected, b);
    return covered && permitsChoice(s, release, b) && grade(s, b) !== undefined && members.some(m => m.role === "primary") &&
      members.every(m => declared.files.members.some(f => f.index === m.index && f.bytes > 0));
  });
}

type Checked = Pick<Bundle, "edition" | "quality" | "id" | "item"> & {
  release: Id, rank: number, content: Coverage<Some<VerifiedMember>>
};

// The exact declared and observed member indexes must agree for every position.
// Index 0 in a second release is unrelated to index 0 in the first release.
export function verified(s: Slice, attempt: Attempt): Checked[] {
  const { release, item, transfer } = attempt;
  const declared = fileReading(s, release, "declared");
  const observed = fileReading(s, release, "observed");
  if (!declared?.reading || !observed?.reading) return [];
  const reading = observed.reading;
  const inspection = s.inspections.find(i => i.transfer === transfer && inputKey(i.input) === inputKey(observed.files.key));
  if (!inspection) return [];
  const accepted = validDeclared(s, attempt);
  const result: Checked[] = [];
  for (const choice of compatibleBundles(reading, item)) {
    const rank = grade(s, choice, true);
    if (rank === undefined || !permitsChoice(s, release, choice)) continue;
    const coverage = choice.coverage;
    const expected = accepted.some(bundle => {
      if (!compatibleClaim(s, bundle, choice)) return false;
      const before = bundle.coverage;
      if (before.kind === "parts" && coverage.kind === "parts") {
        if (before.group !== coverage.group || before.parts.length !== coverage.parts.length) return false;
        return before.parts.every((p, i) => p.position === coverage.parts[i].position &&
          sameMembers(p.content, coverage.parts[i].content));
      }
      return before.kind === "whole" && coverage.kind === "whole" && sameMembers(before.content, coverage.content);
    });
    if (!expected) continue;
    const members = new Map<number, VerifiedMember>();
    for (const member of contents(choice)) {
      const binding = inspection.bindings.find(b => b.index === member.index);
      const size = declared.files.members.find(m => m.index === member.index)?.bytes;
      if (!binding || !size || observed.files.members.find(m => m.index === member.index)?.bytes !== size ||
          !s.files.some(f => f.id === binding.file && f.revision === binding.revision && f.bytes === size)) continue;
      members.set(member.index, { ...binding, role: member.role, inspection: inspection.id,
        reading: { ...reading.key, input: inspection.input }, bundle: choice.id });
    }
    if (contents(choice).some(m => !members.has(m.index))) continue;
    const map = (row: Some<Member>): Some<VerifiedMember> =>
      [members.get(row[0].index)!, ...row.slice(1).map(m => members.get(m.index)!)];
    const content: Checked["content"] = coverage.kind === "whole" ?
      { kind: "whole", content: map(coverage.content) } :
      { ...coverage, parts: [{ position: coverage.parts[0].position, content: map(coverage.parts[0].content) },
        ...coverage.parts.slice(1).map(p => ({ position: p.position, content: map(p.content) }))] };
    result.push({ id: choice.id, item, release, rank, edition: choice.edition, quality: choice.quality, content });
  }
  return result;
}

function sameMembers(a: Some<Member>, b: Some<Member>) {
  return a.length === b.length && a.every((m, i) => m.index === b[i].index && m.role === b[i].role);
}

type Sequence = {
  item: Id, group: Id, through: number, end: End, conflict: boolean, evidence: Set<Id>,
  held: Map<number, Some<VerifiedMember>>, available: Set<number>, base?: Version, selected?: SequenceKey
};

type SequenceKey = Pick<Description, "item" | "edition" | "quality">;
function sequenceKey(s: Slice, entry: SequenceKey, group: Id) {
  return JSON.stringify([entry.item, group, joinKey(s, entry)]);
}
function canOpen(s: Slice, item: Id) {
  const format = s.catalog.items.find(i => i.id === item)?.format;
  return s.policy.sequenceRules.some(r => r.format === format && r.playback === "gap-free");
}
function enough(s: Slice, group: Sequence, positions: ReadonlySet<number> | ReadonlyMap<number, unknown>) {
  // Every position is a positive integer bounded by through. Equal cardinality
  // therefore proves all positions are present, including the first and last.
  return !group.conflict && positions.size === group.through && group.through > 0 &&
    (group.end.kind === "stated" || canOpen(s, group.item));
}

export function collect(s: Slice, items: readonly Id[], attempts: readonly Attempt[]) {
  const sequences = new Map<string, Sequence>();
  function sequence(entry: SequenceKey, group: Id, end: End, positions: readonly number[], evidence: Id) {
    const key = sequenceKey(s, entry, group);
    const prior = s.extents.find(e => e.id === key);
    const seq: Sequence = sequences.get(key) ?? { item: entry.item, group,
      through: prior?.knownThrough ?? 0, end: prior?.end ?? { kind: "open" }, conflict: false,
      evidence: new Set(prior?.evidence), held: new Map(), available: new Set() };
    seq.evidence.add(evidence);
    if (end.kind === "stated") {
      if (seq.end.kind === "stated" && end.total !== seq.end.total) seq.conflict = true;
      seq.end = end;
      seq.through = Math.max(seq.through, end.total);
    }
    for (const p of positions) {
      if (!Number.isSafeInteger(p) || p < 1) seq.conflict = true;
      seq.through = Math.max(seq.through, p);
    }
    if (seq.end.kind === "stated" && seq.through > seq.end.total) seq.conflict = true;
    sequences.set(key, seq);
    return seq;
  }
  for (const version of s.versions) {
    const content = version.content;
    if (!items.includes(version.item) || version.status !== "active" || content.kind !== "parts") continue;
    const seq = sequence(version, content.group, content.end, content.parts.map(p => p.position), version.id);
    seq.base = version;
    seq.selected = version;
    for (const p of content.parts) {
      seq.held.set(p.position, p.content);
      seq.available.add(p.position);
    }
  }

  // Use all credible evidence for the extent. A capacity limit or missing file
  // can make a source unavailable without making the known ending disappear.
  const offers: Offer[] = [];
  // A later batch re-reads prior listings with their new neighbors. Keep the
  // history for replay, but never rank both versions of the same claim.
  const latest = new Map<Id, string>();
  for (const { key, listings } of s.batches)
    if (key.catalog === s.catalog.revision && key.work === s.catalog.work)
      for (const listing of listings) latest.set(listing.id, key.batch);
  for (const batch of s.batches) {
    if (batch.key.catalog !== s.catalog.revision || batch.key.work !== s.catalog.work) continue;
    const reading = s.readings.find((r): r is ListingReading => "results" in r &&
      r.key.assistance.kind === "off" && inputKey(r.key.input) === inputKey(batch.key));
    if (!reading) continue;
    for (const listing of batch.listings) {
      if (latest.get(listing.id) !== batch.key.batch) continue;
      const row = reading.results.find(r => r.listing === listing.id);
      if (!row) continue;
      const prospects: Prospect[] = [];
      const declared = fileReading(s, listing.id, "declared");
      const bytes = declared?.files.members.reduce((sum, member) => sum + member.bytes, 0) ?? listing.bytes;
      const approved = permitted(s, listing.id, bytes)?.revision === listing.source.revision;
      for (const item of items) {
        if (attempts.some(a => a.item === item && a.release === listing.id && a.phase === "rejected")) continue;
        const claim = contribution(s, row, item);
        if (!claim) continue;
        const c = claim.coverage;
        if (c.kind === "parts") {
          const seq = sequence(claim, c.group, c.end, c.parts.map(p => p.position), claim.id);
          if (approved) for (const p of c.parts) seq.available.add(p.position);
        }
        if (approved && !attempts.some(a => a.release === listing.id && a.phase === "checked"))
          prospects.push(claim);
      }
      if (prospects.length) offers.push({ release: listing.id, revision: listing.source.revision,
        reading, bytes: listing.bytes ?? Number.MAX_SAFE_INTEGER, prospects });
    }
  }

  const checked = attempts.filter(a => a.phase === "checked").flatMap(a => verified(s, a))
    .sort((a, b) => b.rank - a.rank || compareId(a.release, b.release) || compareId(a.id, b.id));
  for (const entry of checked) {
    const c = entry.content;
    if (c.kind !== "parts") continue;
    const seq = sequence(entry, c.group, c.end, c.parts.map(p => p.position), entry.id);
    if (seq.selected && !sameEdition(s, seq.selected, entry)) continue;
    // An early file can omit a join field. Once a later file establishes it,
    // that value must constrain every subsequent contribution and extension.
    if (seq.selected) {
      const prior = seq.selected.edition;
      const added = entry.edition.filter(t => !has(prior, t) &&
        s.catalog.fields.some(f => f.key === t[0] && f.use.includes("join")));
      seq.selected = { ...seq.selected, edition: [...prior, ...added] };
    } else seq.selected = entry;
    for (const p of c.parts) {
      if (!seq.held.has(p.position)) seq.held.set(p.position, p.content);
      seq.available.add(p.position);
    }
  }
  const extents: Omit<SequenceExtent, "revision">[] = [];
  for (const [id, seq] of sequences) {
    const evidence = [...seq.evidence].sort();
    extents.push({ id, item: seq.item, group: seq.group, end: seq.end, knownThrough: seq.through,
      evidence: [evidence[0], ...evidence.slice(1)] });
  }
  const versions: Version[] = [];
  for (const entry of checked) {
    const { item, quality } = entry;
    let edition = entry.edition;
    if (versions.some(v => v.item === item)) continue;
    let content: Playable;
    const c = entry.content;
    if (c.kind === "whole") content = c;
    else {
      const seq = sequences.get(sequenceKey(s, entry, c.group))!;
      if (!seq.selected || !sameEdition(s, entry, seq.selected) || !enough(s, seq, seq.held)) continue;
      edition = seq.selected.edition;
      const parts = [...seq.held].sort(([a],[b]) => a - b).map(([position, content]) => ({position, content}));
      const base = { kind: "parts" as const, group: c.group, parts: [parts[0], ...parts.slice(1)] as const };
      content = seq.end.kind === "stated" ? { ...base, end: seq.end, availability: "complete" } :
        { ...base, end: seq.end, availability: "best-effort" };
    }
    const id = content.kind === "whole" ?
      ["version", item, content.content[0].inspection, entry.id].map(encodeURIComponent).join(":") :
      "version:" + encodeURIComponent(JSON.stringify([item, content.parts.map(p =>
        [p.position, ...p.content.map(m => [m.inspection, m.bundle])])]));
    if (!s.versions.some(v => v.id === id && v.status === "active"))
      versions.push({ id, item, edition, quality, status: "private", content });
  }
  return { offers, sequences, versions, extents };
}

type Offer = { release: Id, revision: Id, reading: ListingReading, bytes: number, prospects: Prospect[] };

export function rankOffers(s: Slice, collected: ReturnType<typeof collect>) {
  const ranked = collected.offers.flatMap(offer => {
    let rank = 0, complete = 0, positions = 0, first = Infinity;
    const prospects = offer.prospects.filter(p => {
      const c = p.coverage;
      const held = [...collected.sequences.values()].find(seq => seq.item === p.item && seq.held.size);
      if (c.kind === "parts") {
        const seq = collected.sequences.get(sequenceKey(s, p, c.group))!;
        if ((held && held !== seq) || (seq.selected && !sameEdition(s, p, seq.selected))) return false;
        const needed = new Set(c.parts.map(part => part.position).filter(pos => !seq.held.has(pos)));
        if (!needed.size || seq.conflict) return false;
        for (const position of needed) first = Math.min(first, position);
        if (enough(s, seq, seq.available)) complete++;
        positions += needed.size;
      } else {
        if (held) return false;
        complete++;
        positions++;
      }
      rank += grade(s, p) ?? 0;
      return true;
    });
    return prospects.length ? [{ ...offer, prospects, rank, complete, positions, first }] : [];
  });
  return ranked.sort((a, b) => b.complete - a.complete || b.prospects.length - a.prospects.length ||
    b.rank - a.rank || b.positions - a.positions || a.first - b.first || a.bytes - b.bytes ||
    compareId(a.release, b.release) || compareId(inputKey(a.reading.key.input), inputKey(b.reading.key.input)));
}

export function versionBindings(version: Version) {
  const members = version.content.kind === "whole" ? version.content.content :
    version.content.parts.flatMap(p => p.content);
  const files = new Map<string, {index:number, file:Id, revision:Id}>();
  for (const { index, file, revision } of members) {
    const key = JSON.stringify([file, revision]);
    if (!files.has(key)) files.set(key, { index, file, revision });
  }
  return [...files.values()];
}
