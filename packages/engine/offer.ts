import { inputKey, sameBindings } from "./apply";
import { bindPlan, comparePlans, compareQuality, cover, failedPreflight, playing, projectedPlans, replacement, type Placement, type Replacement } from "./plans";
import { eligibility, rate } from "./values/preference";
import { evaluate, has, sameTerms } from "./quality";
import type { Admission, Attempt, BatchIndex, Playable, SequenceExtent, Slice, VerifiedMember, Version } from "./values/engine";
import type { Bundle, Hints, InputKey, ReadingKey, Coverage, Description, End, Terms, FileReading, Id, ListingReading, Member, Prospect, Some } from "./values/evidence";

type Evaluation = Pick<Slice, "catalog" | "policy" | "versions" | "extents" | "defects">;

// The playing prefix can be shorter than the sequence we have discovered.
// A different encoding cannot erase a gap, contradict a confirmed ending,
// or turn a supported total back into a guess.
function extentOf(s: Evaluation, previous: Version) {
  const content = previous.content;
  if (content.kind !== "parts") return;
  let through = content.parts.length;
  let total = content.end.kind === "stated" ? content.end.total : undefined;
  let conflict = false;
  for (const e of s.extents) {
    if (e.item !== previous.item || e.group !== content.group) continue;
    through = Math.max(through, e.knownThrough);
    if (e.end.kind === "stated") {
      if (total !== undefined && total !== e.end.total) conflict = true;
      total = e.end.total;
    }
  }
  return { through: Math.max(through, total ?? 0), total, conflict: conflict || (total !== undefined && through > total) };
}

// A join field which also identifies the item must be established on both
// sides of a substitution. Joining additional positions can tolerate a missing
// label, but replacing the existing files cannot use absence as agreement.
type ReplacementFacts = Pick<Bundle | Prospect, "edition" | "quality" | "coverage" | "observed">;

function replacementIdentity(s: Evaluation, previous: Version, claim: ReplacementFacts) {
  const prior = previous.content, next = claim.coverage;
  if (prior.kind === "parts") {
    const known = extentOf(s, previous)!;
    if (known.conflict || !previous.edition.length) return false;
    if (next.kind === "whole") {
      if (known.through > prior.parts.length) return false;
    } else if (next.kind !== "parts" || prior.group !== next.group ||
      (next.end.kind === "stated" ? next.end.total < known.through ||
        (known.total !== undefined && next.end.total !== known.total) : known.total !== undefined)) return false;
  } else if (next.kind === "parts" && next.end.kind !== "stated") return false;
  const required = s.catalog.fields.filter(f => f.use.includes("identity") && f.use.includes("join"));
  if (!required.length && prior.kind !== "parts") return true;
  const before = previous.edition, after = claim.edition;
  if (!sameTerms(before, after)) return false;
  return required.every(field => {
    const matches = after.filter(t => t[0] === field.key);
    return matches.length === 1 && !!matches[0]![1].trim() &&
      previous.edition.filter(t => t[0] === field.key).length === 1 &&
      (field.evidence !== "observed" || has(claim.observed, matches[0]!));
  });
}

function grade(s: Evaluation, claim: Bundle | Prospect, evidence: Parameters<typeof evaluate>[2]): number | undefined {
  const assessment = evaluate(s, claim, evidence);
  if (!assessment) return;
  return replacementRank(s, claim, assessment, true);
}

function replacementRank(s: Evaluation, claim: ReplacementFacts,
  assessment: NonNullable<ReturnType<typeof evaluate>>, contribution: boolean) {
  const { item, profile, rank } = assessment;
  const previous = s.versions.find(v => v.item === item.id && v.status === "active");
  // A withdrawn release is still playable. It can be replaced at the same
  // quality, but it cannot waive the identity check or lower the floor.
  const defects = previous && s.defects.filter(d => d.item === previous.item && d.version === previous.id);
  if (defects?.some(d => d.problem !== "withdrawn-release")) return rank;
  if (contribution && previous?.content.kind === "parts" && claim.coverage.kind === "parts" &&
      previous.content.group === claim.coverage.group && sameTerms(previous.quality, claim.quality) &&
      sameEdition(s, previous, claim)) return rank;
  if (previous) {
    if (!replacementIdentity(s, previous, claim)) return;
    const current = rate(profile, [...previous.edition, ...previous.quality]).rank;
    // A contribution cannot claim any savings until the entire plan is known.
    const difference = compareQuality([rank], [current]);
    if (!current || difference > 0 || (!difference && !defects?.length)) return;
  }
  return rank;
}

export function admissionFor(s: Slice, release: Id, bytes?: number): { admission: Admission; fits: boolean } | undefined {
  const admission = s.admissions.find(a => a.release === release);
  if (admission?.approval !== "granted" || s.defects.some(d => d.source &&
      (d.source.release === release || d.source.identity === admission.identity))) return;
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
  if (bytes !== undefined && (bytes <= 0 || bytes > (s.policy.maximumBytes ?? Infinity))) return;
  const free = device?.online && device.availableBytes !== undefined ?
    device.availableBytes - device.reservedBytes - outstanding : 0;
  return { admission, fits: free > 0 && need <= free };
}

export function compareId(a: Id, b: Id) { return a < b ? -1 : a > b ? 1 : 0; }

export function bestClaim<T extends Prospect | Bundle>(s: Evaluation, claims: readonly T[], item: Id, final = false) {
  return claims.flatMap(claim => {
    if (claim.item !== item || claim.coverage.kind === "unknown") return [];
    const rank = grade(s, claim, final ? "final" : "partial");
    return rank === undefined ? [] : [{ claim, rank }];
  }).sort((a, b) => b.rank - a.rank || compareId(a.claim.id, b.claim.id))[0];
}

// Recheck every live pin as the evidence changes. A listing cannot authorize
// a different edition in the file list. One claimant cannot override another.
function permitsChoice(s: Slice, release: Id, claim: Description) {
  if (s.importGrant?.item === claim.item && !s.importGrant.releases.includes(release)) return false;
  return s.demands.every(({state, item, pin}) => {
    if (state !== "wanted" || item !== claim.item || !pin) return true;
    // A completed selection protects exactly the copy now playing.
    // Its replacement needs a verified report about that same copy.
    if (pin.kind === "hold") return s.versions.some(v=>v.item===item && v.id===pin.id && v.status==="active") &&
      s.defects.some(d=>d.item===item && d.version===pin.id && d.problem==="wrong-content" && d.evidence.kind==="report");
    if (pin.kind === "release") return pin.id === release;
    if (pin.kind === "ordered") return pin.releases.includes(release);
    const editions = claim.edition.filter(([key]) => key === "edition");
    return editions.length === 1 && editions[0]![1] === pin.id;
  });
}

// The reason for opening or waking work must be a contribution the same
// item could actually use during selection. Admission is checked separately
// once the physical resource and placement are known.
export function contribution(s: Slice, row: ListingReading["results"][number], item: Id) {
  if (s.defects.some(d => d.item === item && d.source?.release === row.listing)) return;
  if (row.conflicts.some(c => !c.item || c.item === item)) return;
  const choice = bestClaim(s, row.prospects, item);
  if (!choice || !permitsChoice(s, row.listing, choice.claim)) return;
  return choice.claim;
}

function authorized<K extends InputKey>(s:Slice,key:K,hints?:Hints<K>) {
  const policy=s.policy.assistance;
  return hints && inputKey(hints.input)===inputKey(key) && policy.mode!=="off" &&
    hints.model.model===policy.model.model && hints.model.prompt===policy.model.prompt &&
    hints.model.schema===policy.model.schema ? hints : undefined;
}
function matchesReading(key:ReadingKey<InputKey>, input:InputKey, hints?:Hints<InputKey>) {
  if (inputKey(key.input)!==inputKey(input)) return false;
  const used=key.assistance;
  return hints ? used.kind==="used" && used.reply===hints.reply && used.model.model===hints.model.model &&
    used.model.prompt===hints.model.prompt && used.model.schema===hints.model.schema : used.kind==="off";
}

export function listingReading(s:Slice,batch:BatchIndex) {
  const hints=authorized(s,batch.key,batch.hints);
  const reading=s.readings.find((r):r is ListingReading=>"results" in r && matchesReading(r.key,batch.key,hints));
  return {reading,hints};
}

export function fileReading(s: Slice, release: Id, stage: "declared" | "observed") {
  const files = s.fileLists.find(r => r.key.release === release && r.key.stage === stage);
  if (!files || files.key.catalog !== s.catalog.revision) return;
  // A confirmation belongs to this exact metafile. Inspection rechecks
  // the same spans against the actual members and all newly observed facts.
  const declared = stage === "declared" ? files :
    s.fileLists.find(r => r.key.release === release && r.key.stage === "declared");
  const prior=declared && authorized(s,declared.key,declared.hints);
  const hints=prior && files.key.reader===prior.input.reader && files.key.catalog===prior.input.catalog &&
    files.key.schema===prior.input.schema && files.key.work===prior.input.work && files.key.format===prior.input.format
    ? {...prior,input:files.key} : undefined;
  const reading=s.readings.find((r):r is FileReading=>"bundles" in r && matchesReading(r.key,files.key,hints));
  return { files, reading, hints };
}

function sameEdition(s: Evaluation, a: Pick<Version, "edition" | "quality">, b: Pick<Description, "edition" | "quality">) {
  return agrees(s,[...a.edition,...a.quality],[...b.edition,...b.quality]);
}

function agrees(s:Evaluation, left:Terms, right:Terms) {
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

// Only a reader that supplied the grouping facts can refine a group.
// A later observation of the SAME release may add a fact, never reverse
// or drop one. Joining different releases still requires the exact group.
function refines(before:Prospect | Bundle, after:Prospect | Bundle) {
  const a=before.coverage, b=after.coverage;
  if (before.item!==after.item || a.kind!=="parts" || b.kind!=="parts") return false;
  const known=a.groupFacts, found=b.groupFacts;
  return !!known && !!found && known.length<found.length && known.every(term=>has(found,term)) &&
    found.every(([key],i)=>found.findIndex(([other])=>other===key)===i);
}

function compatibleClaim(s: Slice, before: Prospect | Bundle, after: Bundle) {
  const a = before.coverage, b = after.coverage;
  // A whole release may offer multiple containers. An explicit identity
  // conflict (for example two edition numbers) still disqualifies it.
  if (a.kind !== "parts" || b.kind !== "parts") return a.kind === b.kind && agrees(s,before.edition,after.edition);
  return (a.group === b.group || refines(before,after)) && sameEdition(s, before, after) &&
    !(a.end.kind === "stated" && b.end.kind === "stated" && a.end.total !== b.end.total) &&
    a.parts.some(p => b.parts.some(q => q.position === p.position));
}

// An unnumbered listing can describe a single item delivered in several
// files. Only refine the listing at admission. Observations must still match
// the exact declared members, and an open end stays open for later additions.
function numberedSet(s: Slice, listing: Description, reading: FileReading, bundles: Bundle[]) {
  const first = bundles[0];
  if (bundles.length < 2 || first.coverage.kind !== "parts" ||
      reading.unresolved.length || reading.conflicts.some(c => c.reason !== "extra-or-archive") ||
      reading.bundles.length !== bundles.length) return false;
  const seen = new Set<number>(), members = new Set<number>();
  let stated = false;
  for (const b of bundles) {
    const c = b.coverage;
    if (c.kind !== "parts" || c.group !== first.coverage.group || c.parts.length !== 1 ||
        !sameEdition(s, listing, b) || !sameTerms(first.edition, b.edition) ||
        !sameTerms(first.quality, b.quality)) return false;
    const position = c.parts[0].position;
    if (!Number.isSafeInteger(position) || position < 1 || position > bundles.length || seen.has(position)) return false;
    seen.add(position);
    for (const m of c.parts[0].content) {
      if (members.has(m.index)) return false;
      members.add(m.index);
    }
    if (c.end.kind === "stated") {
      if (c.end.total !== bundles.length) return false;
      stated = true;
    }
  }
  return stated || canOpen(s, listing.item);
}

export function validDeclared(s: Slice, { release, item, candidate }: Attempt) {
  const declared = fileReading(s, release, "declared");
  if (!declared?.reading) return [];
  let expected: Prospect | Bundle | undefined;
  if (candidate.kind === "prospect") {
    const batch=s.batches.find(b=>inputKey(b.key)===inputKey(candidate.key.input));
    const reading=batch && listingReading(s,batch).reading;
    expected = reading?.results.find(row => row.listing === release)?.prospects.find(row => row.id === candidate.prospect);
  } else {
    expected = declared.reading.bundles.find(b => b.id === candidate.bundle);
  }
  if (!expected || expected.item !== item) return [];
  const bundles = compatibleBundles(declared.reading, item).filter(b => {
    const members = contents(b);
    return permitsChoice(s, release, b) && grade(s, b, "declared") !== undefined && members.some(m => m.role === "primary") &&
      members.every(m => declared.files.members.some(f => f.index === m.index && f.bytes > 0));
  });
  if (candidate.kind === "prospect" && expected.coverage.kind === "whole" &&
      numberedSet(s, expected, declared.reading, bundles)) return bundles;
  return bundles.filter(b => candidate.kind === "prospect" ? compatibleClaim(s, expected, b) :
    expected.coverage.kind === "whole" ? b.id === expected.id :
    b.coverage.kind === "parts" && expected.coverage.kind === "parts" && b.coverage.group === expected.coverage.group &&
      sameEdition(s, expected, b));
}

type Checked = Pick<Bundle, "edition" | "quality" | "id" | "item"> & {
  release: Id, rank: number, replace?: true, content: Coverage<Some<VerifiedMember>>
};

// The exact declared and observed member indexes must agree for every position.
// Index 0 in a second release is unrelated to index 0 in the first release.
function verifiedItem(s: Slice, attempt: Attempt, reuse?: Bundle): Checked[] {
  const { release, item, transfer } = attempt;
  const declared = fileReading(s, release, "declared");
  const observed = fileReading(s, release, "observed");
  if (!declared?.reading || !observed?.reading) return [];
  const reading = observed.reading;
  const inspection = s.inspections.find(i => i.transfer === transfer && inputKey(i.input) === inputKey(observed.files.key));
  if (!inspection) return [];
  const accepted = reuse ? [reuse] : validDeclared(s, attempt);
  const result: Checked[] = [];
  const confirmed = new Set<Bundle>();
  for (const choice of compatibleBundles(reading, item)) {
    const rank = reuse ? evaluate(s, choice, "final")?.rank : grade(s, choice, "final");
    if (rank === undefined || !permitsChoice(s, release, choice)) continue;
    const coverage = choice.coverage;
    const expected = accepted.find(bundle => {
      if (!compatibleClaim(s, bundle, choice)) return false;
      const before = bundle.coverage;
      if (before.kind === "parts" && coverage.kind === "parts") {
        if (before.parts.length !== coverage.parts.length) return false;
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
    confirmed.add(expected);
    result.push({ id: choice.id, item, release, rank, edition: choice.edition, quality: choice.quality, content });
  }
  // A missing last member can look like a shorter gap-free recording. A
  // declaration has already established that the missing position exists.
  if (accepted.some(b => b.coverage.kind === "parts" && !confirmed.has(b))) return [];
  if (result.length > 1 && result[0].content.kind === "parts") {
    const combined = { edition: result.flatMap(b => b.edition), quality: result.flatMap(b => b.quality) };
    if (!result.every(b => sameEdition(s, combined, b))) return [];
  }
  return result;
}

export function replacementPlan(s: Slice, row: ListingReading["results"][number], eligible: readonly Id[]) {
  return replacement(s, row, eligible, (v, p) => replacementIdentity(s, v, p));
}

export function currentPlan(s: Slice, release: Id, eligible: readonly Id[]) {
  if (!s.versions.some(v => v.status === "active")) return;
  const batch = [...s.batches].reverse().find(b => b.key.catalog === s.catalog.revision && b.key.work === s.catalog.work &&
    b.listings.some(l => l.id === release));
  if (!batch) return;
  const {reading}=listingReading(s,batch);
  const row = reading?.results.find(r => r.listing === release);
  if (row) return replacementPlan(s, row, eligible);
}

// Recheck the outcome as a whole even if the transfer required fresh bytes.
// An isolated download cannot turn a partial or downgraded set into a win.
export function verified(s: Slice, attempts: readonly Attempt[], eligible: readonly Id[]): Checked[] {
  const { release, transfer } = attempts[0]!;
  const add = s.registrations?.find(i => i.action.release === release)?.action;
  if (add?.kind !== "add") return [];
  const plan = currentPlan(s, release, eligible);
  if (!plan) {
    if (add.access.kind === "read-only" || attempts.some(a => !validDeclared(s, a).length)) return [];
    return attempts.flatMap(a => verifiedItem(s, a));
  }
  const t = s.transfers.find(t => t.id === transfer && t.release === release);
  const declared = fileReading(s, release, "declared"), observed = fileReading(s, release, "observed");
  if (attempts.length !== plan.sources.length || !declared?.reading || !observed?.reading ||
      inputKey(add.expected) !== inputKey(declared.files.key) || !t || t.protection !== add.access.kind ||
      t.authority !== "managed" || t.state !== "seeding" || plan.sources.some(r => r.transfers.includes(t.id))) return [];
  const before = bindPlan(s, plan, declared.files, declared.reading);
  const after = bindPlan(s, plan, observed.files, observed.reading);
  const inspection = s.inspections.find(i => i.transfer === transfer && inputKey(i.input) === inputKey(observed.files.key));
  if (!inspection || inspection.bindings.length !== declared.files.members.length ||
      new Set(inspection.bindings.map(b => b.file)).size !== declared.files.members.length ||
      !declared.files.members.every(m => t.members.some(r => r.index === m.index && r.complete)) ||
      !before || !after) return [];
  if (add.access.kind === "read-only" && (!before.reuse || !after.reuse ||
      !sameBindings(before.reuse, add.access.existing) || !sameBindings(after.reuse, add.access.existing))) return [];
  const results: Checked[] = [];
  for (const bundle of before.bundles) {
    const attempt = attempts.find(a => a.item === bundle.item && a.transfer === transfer);
    if (!attempt || attempt.candidate.kind !== "bundle" || attempt.candidate.bundle !== bundle.id) return [];
    const checked = verifiedItem(s, attempt, bundle);
    if (checked.length !== 1) return [];
    results.push({ ...checked[0]!, replace: true });
  }
  return results;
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
  const prior = s.versions.find(v => v.item === entry.item && v.status === "active");
  // A substitution must supply its own entire set at one quality. An
  // extension keeps the existing key and may retain its verified prefix.
  const key = [entry.item, group, joinKey(s, entry)];
  if (prior && (prior.content.kind === "whole" || !sameTerms(prior.quality, entry.quality)))
    key.push(JSON.stringify(entry.quality.map(t => JSON.stringify(t)).sort()));
  return JSON.stringify(key);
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

export function collect(s: Slice, items: readonly Id[], attempts: readonly Attempt[], eligible: readonly Id[]) {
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
    if (s.defects.some(d => d.item === version.item && d.version === version.id)) continue;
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
  const capacity = new Map<Id, Id>();
  // For an uninspected companion, an already chosen group is only a
  // reason to snatch. Its metafile must independently establish that group.
  let chosen:Bundle[]|undefined;
  function forRanking(claim:Prospect, reading?:FileReading):Prospect {
    const c=claim.coverage;
    if (c.kind!=="parts" || !c.groupFacts) return claim;
    const candidates=reading ? compatibleBundles(reading,claim.item).filter(b=>compatibleClaim(s,claim,b)) :
      chosen ??= attempts.flatMap(a=>a.phase==="receiving" || a.phase==="checked" ? validDeclared(s,a) : []);
    const match=candidates.find(b=>refines(claim,b) && sameEdition(s,claim,b));
    const group=match?.coverage;
    if (group?.kind!=="parts") return claim;
    return {...claim,coverage:{...c,group:group.group,groupFacts:group.groupFacts}};
  }
  // A later batch re-reads prior listings with their new neighbors. Keep the
  // history for replay, but never rank both versions of the same claim.
  const latest = new Map<Id, string>();
  for (const { key, listings } of s.batches)
    if (key.catalog === s.catalog.revision && key.work === s.catalog.work)
      for (const listing of listings) latest.set(listing.id, key.batch);
  for (const batch of s.batches) {
    if (batch.key.catalog !== s.catalog.revision || batch.key.work !== s.catalog.work) continue;
    const {reading}=listingReading(s,batch);
    if (!reading) continue;
    for (const listing of batch.listings) {
      if (latest.get(listing.id) !== batch.key.batch) continue;
      const row = reading.results.find(r => r.listing === listing.id);
      if (!row) continue;
      const prospects: Prospect[] = [];
      const declared = fileReading(s, listing.id, "declared");
      const bytes = declared?.files.members.reduce((sum, member) => sum + member.bytes, 0) ?? listing.bytes;
      const placement = admissionFor(s, listing.id, bytes);
      const identity = declared?.files.key.revision ?? placement?.admission.identity;
      if (identity && s.transfers.some(t=>t.identity===identity && t.release!==listing.id)) continue;
      const approved = placement?.admission.revision === listing.source.revision;
      if (approved && !placement.fits) capacity.set(listing.id, placement.admission.placement.device);
      const plan = approved && replacementPlan(s, row, eligible);
      if (plan) {
        if (!attempts.some(a => (a.release === listing.id && a.phase === "rejected") ||
            (a.phase === "checked" && plan.sources.some(r => r.prospect.item === a.item))))
          offers.push({ release: listing.id, revision: listing.source.revision, reading,
            bytes: bytes ?? Number.MAX_SAFE_INTEGER, prospects: plan.sources.map(r => r.prospect), plan });
        continue;
      }
      for (const item of items) {
        if (attempts.some(a => a.item === item && a.release === listing.id && a.phase === "rejected")) continue;
        const raw = contribution(s, row, item);
        if (!raw) continue;
        const claim = forRanking(raw,declared?.reading);
        const c = claim.coverage;
        if (c.kind === "parts") {
          const seq = sequence(claim, c.group, c.end, c.parts.map(p => p.position), claim.id);
          if (approved && placement.fits) for (const p of c.parts) seq.available.add(p.position);
        }
        if (approved && !attempts.some(a => a.release === listing.id && a.phase === "checked"))
          prospects.push(claim);
      }
      if (prospects.length) offers.push({ release: listing.id, revision: listing.source.revision,
        reading, bytes: bytes ?? Number.MAX_SAFE_INTEGER, prospects });
    }
  }

  // Rebuild reservations from accepted declarations on every turn. A
  // registration can cover several positions, but none of them is playable
  // until inspection has supplied the exact files and their revisions.
  const pending = new Map<Id, Bundle[] | null>();
  const receiving = new Set<Id>();
  for (const attempt of attempts) {
    if (attempt.phase !== "receiving") continue;
    receiving.add(attempt.release);
    const bundles = validDeclared(s, attempt);
    const previous = pending.get(attempt.item);
    pending.set(attempt.item, !bundles.length || previous === null ? null : [...(previous ?? []), ...bundles]);
    for (const bundle of bundles) {
      const c = bundle.coverage;
      if (c.kind !== "parts") continue;
      const seq = sequence(bundle, c.group, c.end, c.parts.map(p => p.position), bundle.id);
      for (const p of c.parts) seq.available.add(p.position);
    }
  }
  const settled = attempts.filter(a => a.phase === "checked");
  const checked = [...new Set(settled.map(a => a.release))]
    .flatMap(release => verified(s, settled.filter(a => a.release === release), eligible))
    .sort((a, b) => b.rank - a.rank || compareId(a.release, b.release) || compareId(a.id, b.id));
  for (const entry of checked) {
    const c = entry.content;
    if (c.kind !== "parts") continue;
    const seq = sequence(entry, c.group, c.end, c.parts.map(p => p.position), entry.id);
    if (seq.selected && !sameEdition(s, seq.selected, entry)) continue;
    if (entry.replace) {
      seq.held.clear();
      seq.selected = entry;
    }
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
  // Include new evidence from this very turn, even if none of the new
  // encodings is currently available in full. Held files stay on their own
  // sequence, only the supported range is shared.
  const gaps = new Set<Id>();
  for (const base of sequences.values()) {
    if (!base.base || base.base.content.kind !== "parts") continue;
    const related = [...sequences.values()].filter(seq => seq.item === base.item && seq.group === base.group);
    const known = extentOf(s, base.base)!;
    const through = Math.max(known.through, ...related.map(seq => seq.through));
    if (through > base.base.content.parts.length || known.conflict) gaps.add(base.item);
    for (const seq of related) {
      seq.through = through;
      if (seq.end.kind === "stated" && seq.end.total !== through) seq.conflict = true;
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
    if (c.kind === "whole") {
      if (gaps.has(item)) continue;
      content = c;
    } else {
      const seq = sequences.get(sequenceKey(s, entry, c.group))!;
      if (!seq.selected || !sameEdition(s, entry, seq.selected) || !enough(s, seq, seq.held)) continue;
      edition = seq.selected.edition;
      const parts = [...seq.held].sort(([a],[b]) => a - b).map(([position, content]) => ({position, content}));
      const base = { kind: "parts" as const, group: c.group, parts: [parts[0], ...parts.slice(1)] as const };
      content = seq.end.kind === "stated" ? { ...base, end: seq.end, availability: "complete" } :
        { ...base, end: seq.end, availability: "best-effort" };
    }
    // An explicit list authorizes exactly those contributors in playback
    // order. A gap-free prefix or an unselected incumbent is insufficient.
    const ordered = s.demands.flatMap(d => d.item === item && d.state === "wanted" && d.pin?.kind === "ordered" ? [d.pin.releases] : []);
    if (s.importGrant?.item === item) ordered.push(s.importGrant.releases);
    if (ordered.length) {
      const members = content.kind === "whole" ? content.content : content.parts.flatMap(p => p.content);
      const sources = members.map(m => m.reading.input.release).filter((id,i,all) => !i || id !== all[i-1]);
      if (ordered.some(releases => releases.length !== sources.length ||
          releases.some((id,i) => id !== sources[i]))) continue;
    }
    const id = content.kind === "whole" ?
      ["version", item, content.content[0].inspection, entry.id].map(encodeURIComponent).join(":") :
      "version:" + encodeURIComponent(JSON.stringify([item, content.parts.map(p =>
        [p.position, ...p.content.map(m => [m.inspection, m.bundle])])]));
    if (!s.versions.some(v => v.id === id && v.status === "active"))
      versions.push({ id, item, edition, quality, status: "private", content });
  }
  return { offers, sequences, versions, extents, gaps, pending, receiving, capacity };
}

type Offer = { release: Id, revision: Id, reading: ListingReading, bytes: number, prospects: Prospect[], plan?: Replacement };

export function rankOffers(s: Slice, collected: ReturnType<typeof collect>, targets: readonly Id[],
  space: "available" | "after-measurement" = "available") {
  const current = playing(s);
  const costs = new Map<Id, number>();
  const limit = Math.max(1, s.policy.maxPlans);
  // A release must be disjoint as a whole. Its second item cannot override
  // a collision with a transfer that already owns the first one.
  function complements(claim: Prospect | Bundle) {
    const pending = collected.pending.get(claim.item);
    if (pending === undefined) return true;
    const c = claim.coverage;
    if (c.kind !== "parts" || !pending) return false;
    const key = sequenceKey(s, claim, c.group);
    const seq = collected.sequences.get(key);
    if (!seq || seq.conflict || (seq.selected && !sameEdition(s, seq.selected, claim)) ||
        (c.end.kind === "stated" && (c.end.total < seq.through ||
          (seq.end.kind === "stated" && c.end.total !== seq.end.total))) ||
        (seq.end.kind === "stated" && c.parts.some(p => p.position > seq.through))) return false;
    return pending.every(other => {
      const before = other.coverage;
      return before.kind === "parts" && sequenceKey(s, other, before.group) === key &&
        sameEdition(s, claim, other) && !before.parts.some(a => c.parts.some(b => b.position === a.position));
    });
  }
  const eligible = collected.offers.filter(offer => {
    if (space === "available" && collected.capacity.has(offer.release)) return false;
    if (!collected.pending.size) return true;
    if (collected.receiving.has(offer.release) || !offer.prospects.every(complements)) return false;
    // A title may not mention every member. Recheck before committing an add.
    const declared = fileReading(s, offer.release, "declared")?.reading;
    return !declared || declared.bundles.every(complements);
  });
  const options = eligible.flatMap(offer => {
    const proposed: Placement[] = [];
    let positions = 0, first = Infinity;
    const prospects = offer.prospects.filter(p => {
      if (!targets.includes(p.item)) return false;
      const c = p.coverage;
      const held = [...collected.sequences.values()].find(seq => seq.item === p.item &&
        seq.held.size > (seq.base?.content.kind === "parts" ? seq.base.content.parts.length : 0));
      const rank = evaluate(s, p, "partial")?.rank;
      if (rank === undefined) return false;
      if (c.kind === "parts" && !offer.plan) {
        const key = sequenceKey(s, p, c.group);
        const seq = collected.sequences.get(key)!;
        if ((held && held !== seq) || (seq.selected && !sameEdition(s, p, seq.selected))) return false;
        const needed = new Set(c.parts.map(part => part.position).filter(pos => !seq.held.has(pos)));
        if (!needed.size || seq.conflict) return false;
        for (const position of needed) first = Math.min(first, position);
        const alternatives = eligible.flatMap(o => o.prospects.flatMap(other => {
          const parts = other.coverage;
          if (parts.kind !== "parts" || sequenceKey(s, other, parts.group) !== key || !sameEdition(s,p,other)) return [];
          return [{release:o.release, positions:parts.parts.map(x => x.position), bytes:o.bytes}];
        }));
        const claimed = new Set(seq.held.keys());
        for (const bundle of collected.pending.get(p.item) ?? []) {
          if (bundle.coverage.kind === "parts") for (const part of bundle.coverage.parts) claimed.add(part.position);
        }
        const available = space === "available" ? seq.available :
          new Set([...claimed, ...alternatives.flatMap(a => a.positions)]);
        const releases = enough(s, seq, available) && cover(claimed, seq.through,
          { release:offer.release, bytes:offer.bytes, positions:[...needed] }, alternatives, limit);
        if (releases) {
          const retained = seq.base ? current.find(v => v.item === p.item)?.transfers ?? [] : [];
          proposed.push({item:p.item, rank, transfers:[...retained, ...releases]});
        } else if (!seq.base && current.some(v => v.item === p.item)) return false;
        positions += needed.size;
      } else {
        if (held || collected.gaps.has(p.item)) return false;
        proposed.push({ item:p.item, rank, transfers:[offer.release] });
        positions++;
      }
      return true;
    });
    if (!prospects.length || (offer.plan && prospects.length !== offer.plan.sources.length)) return [];
    const declared = fileReading(s, offer.release, "declared");
    const reusable = offer.plan && declared?.reading && !failedPreflight(s, declared.files.key) &&
      bindPlan(s, offer.plan, declared.files, declared.reading)?.reuse;
    costs.set(offer.release, reusable ? 0 : offer.bytes);
    const identified = prospects.every(p => evaluate(s, p, "identified"));
    return [{ ...offer, prospects, proposed, identified, indivisible:!!offer.plan, positions, first }];
  });
  const ranked = projectedPlans(options, current, costs, limit);
  return ranked.sort((a, b) => comparePlans(a.outcome, b.outcome) ||
    Number(b.identified) - Number(a.identified) || b.positions - a.positions || a.first - b.first || a.bytes - b.bytes ||
    compareId(a.release, b.release) || compareId(inputKey(a.reading.key.input), inputKey(b.reading.key.input)));
}

// Local playback is already measured. Apply the new target's requirements
// and ordering to those facts, not the source owner's preference ranking.
export function reusableVersion(s: Slice, item: Id): Version | undefined {
  const target=s.catalog.items.find(i=>i.id===item);
  const profile=s.policy.profiles.find(p=>p.item===item)?.profile;
  if (!target?.subject || !profile || s.importGrant || s.demands.some(d=>d.item===item && d.state==="wanted" && d.pin)) return;
  const previous=s.versions.find(v=>v.item===item && v.status==="active");
  const options=(s.local ?? []).flatMap(({subject,publication,revision,version,files,inspections,blocked,extents})=>{
    if (blocked || !revision || !publication ||
        s.versions.some(v=>v.status==="retired" && v.item===item && v.reusedFrom?.revision===revision) ||
        version.status!=="active" || version.item===item || target.subject!==subject ||
        s.defects.some(d=>d.version===version.id)) return [];
    const terms=[...version.edition,...version.quality];
    if (eligibility(profile,terms)!=="eligible" || !target.identity.every(t=>has(terms,t) &&
        !version.edition.some(([key,value])=>key===t[0] && value!==t[1]))) return [];
    const content=version.content;
    if (content.kind==="parts") {
      // A gap can be discovered under either policy after publication.
      // Check both extents without combining files from different readings.
      const source=extentOf({...s,extents:extents ?? []},version)!;
      const destination=extentOf(s,{...version,item})!;
      if (source.conflict || destination.conflict || source.through!==content.parts.length ||
          destination.through!==content.parts.length || content.parts.some((p,i)=>p.position!==i+1 || !p.content.length) ||
          (content.end.kind==="open" && !canOpen(s,item))) return [];
    }
    const members=versionMembers(version);
    if (!members.length || (previous && sameBindings(versionBindings(previous),versionBindings(version)))) return [];
    for (const m of members) {
      const inspection=inspections.find(i=>i.id===m.inspection);
      if (!inspection?.expected || inspection.input.work!==s.catalog.work || inspection.input.format!==target.format ||
          inputKey(inspection.input)!==inputKey(m.reading.input) ||
          !inspection.bindings.some(b=>b.index===m.index && b.file===m.file && b.revision===m.revision) ||
          !files.some(f=>f.id===m.file && f.revision===m.revision && f.bytes>0) ||
          s.defects.some(d=>d.source && (d.source.release===inspection.input.release ||
            d.source.identity===inspection.expected!.revision))) return [];
    }
    // A complete local recording competes as a replacement, never as an
    // extension. A published label alone cannot prove an observed join.
    const rank=replacementRank(s,{...version,coverage:content,observed:[]},
      {item:target,profile,...rate(profile,terms)},false);
    return rank===undefined ? [] : [{publication,revision,version,rank}];
  });
  const choice=options.sort((a,b)=>b.rank-a.rank || compareId(a.version.id,b.version.id) || compareId(a.version.item,b.version.item))[0];
  if (!choice) return;
  const {version,publication,revision}=choice;
  return {item,content:version.content,edition:version.edition,quality:version.quality,
    status:"private",id:"local:"+JSON.stringify([item,publication,revision]),
    reusedFrom:{item:version.item,publication,revision}};
}

export function versionMembers(version: Version) {
  return version.content.kind === "whole" ? version.content.content : version.content.parts.flatMap(p => p.content);
}

export function versionBindings(version: Version) {
  const members = versionMembers(version);
  const files = new Map<string, {index:number, file:Id, revision:Id}>();
  for (const { index, file, revision } of members) {
    const key = JSON.stringify([file, revision]);
    if (!files.has(key)) files.set(key, { index, file, revision });
  }
  return [...files.values()];
}
