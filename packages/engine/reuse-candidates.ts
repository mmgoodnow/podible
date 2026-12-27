import { inputKey } from "./apply";
import { reuseBudget, validReusePolicy } from "./reuse-match";
import { compareId } from "./offer";
import { matchesBatch } from "./receipts";
import type { Event, ReuseCandidate, ReusePolicy, Slice, Version } from "./values/engine";
import type { Id, ListingReading, Prospect } from "./values/evidence";

type Observation = Extract<Event, { kind: "reuse-candidates" }>;
type Choice = ReuseCandidate & { provider: Id, difference: number, identity?: Id };

// Quality labels may disagree even for the same files. A different edition,
// conflicting numbering or a part we don't have is a different proposition.
function overlap(version: Version, claim: Prospect) {
  const prior = version.content, next = claim.coverage;
  if (claim.edition.some(([key, value]) => version.edition.some(t => t[0] === key && t[1] !== value)))
    return;
  if (prior.kind === "whole") return next.kind === "whole" ? prior.content : undefined;
  if (next.kind !== "parts" || next.group !== prior.group ||
      (next.end.kind === "stated" && prior.end.kind === "stated" && next.end.total !== prior.end.total)) return;
  const positions = new Set(next.parts.map(p => p.position));
  const parts = prior.parts.filter(p => positions.has(p.position));
  if (parts.length === next.parts.length) return parts.flatMap(p => p.content);
}

// Compare advertised size with the distinct files cited by this reading,
// including the case where one file plays several items. Use the configured
// budget to allow ancillary files in either layout. Only exact lengths bind.
function offered(s: Slice, row: ListingReading["results"][number], bytes: number, format: string,
  policy: ReusePolicy): Pick<Choice, "items" | "versions" | "difference" | "origins"> | undefined {
  if (!Number.isSafeInteger(bytes) || bytes <= 0 || !row.prospects.length ||
      row.conflicts.length || row.unresolved.length) return;
  const versions = new Map<Id, Id>(), files = new Map<Id, number>(), sources = new Set<Id>();
  let differentQuality = false;
  for (const claim of row.prospects) {
    const item = s.catalog.items.find(i => i.id === claim.item && i.format === format);
    const version = s.versions.find(v => v.item === claim.item && v.status === "active");
    if (!item || !version || versions.has(item.id) || s.defects.some(d => d.version === version.id) ||
        !s.demands.some(d => d.item === item.id && d.state === "wanted") ||
        item.identity.some(([k, v]) => claim.edition.some(t => t[0] === k && t[1] !== v))) return;
    differentQuality ||= claim.quality.some(([key, value]) =>
      version.quality.some(t => t[0] === key && t[1] !== value));
    const members = overlap(version, claim);
    if (!members?.length) return;
    versions.set(item.id, version.id);
    for (const binding of members) {
      const file = s.files.find(f => f.id === binding.file && f.revision === binding.revision);
      if (!file || file.bytes <= 0 || !Number.isSafeInteger(file.bytes)) return;
      files.set(file.id, file.bytes);
      sources.add(binding.reading.input.release);
    }
  }
  // The saved reading contains no member names. Distinct retained files of
  // equal length have no unique binding here. Never fetch a whole pack just
  // to guess. A single file shared by several items was counted once above.
  if (new Set(files.values()).size !== files.size) return;
  const available = [...files.values()].reduce((a, b) => a + b, 0);
  const difference = Math.abs(bytes - available), total = Math.max(bytes, available);
  // A contradictory encoding label can be a spelling or labeling error.
  // Without an exact byte count there is no corroborating evidence for it.
  if (differentQuality && difference) return;
  const budget = reuseBudget(policy, total, Math.min(bytes, available), difference);
  if (!budget.enough || !budget.withinBudget || !Number.isSafeInteger(available)) return;
  const [first, ...others] = [...versions.keys()].sort(compareId);
  const [origin, ...rest] = [...sources].sort(compareId);
  if (!first || !origin) return;
  return { difference: difference / total, items: [first, ...others], origins: [origin, ...rest],
    versions: [versions.get(first)!, ...others.map(i => versions.get(i)!)] };
}

export function alternatives(s: Slice, observation: Observation): ReuseCandidate[] {
  const keys = new Set(observation.keys.map(inputKey));
  const prior = s.reuseCandidates?.filter(c => keys.has(inputKey(c.key))) ?? [];
  const limit = Math.min(observation.limit ?? s.policy.maxInspections, s.policy.maxInspections) - prior.length;
  if (!Number.isSafeInteger(limit) || limit < 1 || !validReusePolicy(observation.policy)) return [];
  const known = new Map(observation.known?.map(r => [r.release, r]));
  const providers = new Map(s.batches.flatMap(b => b.listings.map(l =>
    [l.id, known.get(l.id)?.provider ?? l.source.source] as const)));
  const excluded = new Set<Id>(), identities = new Set<Id>(), used = new Set<string>();
  const scope = (provider: Id, item: Id) => JSON.stringify([provider, item]);
  function skip(release: Id, identity?: Id) {
    excluded.add(release);
    if (identity) identities.add(identity);
  }
  for (const r of observation.known ?? []) {
    if (r.selected || r.registered || r.blocked) skip(r.release, r.identity);
  }
  for (const t of s.transfers) if (t.state !== "absent") skip(t.release, t.identity);
  for (const v of s.versions) if (v.status === "active") {
    const members = v.content.kind === "whole" ? v.content.content : v.content.parts.flatMap(p => p.content);
    for (const { reading: { input: { release } } } of members) {
      const source = known.get(release)?.provider ?? providers.get(release);
      if (source) used.add(scope(source, v.item));
      skip(release, known.get(release)?.identity);
    }
  }
  for (const candidate of prior) {
    const provider = providers.get(candidate.release);
    if (provider) candidate.items.forEach(i => used.add(scope(provider, i)));
    skip(candidate.release, known.get(candidate.release)?.identity);
  }
  const choices: Choice[] = [];
  for (const key of observation.keys) {
    if (key.catalog !== s.catalog.revision || key.work !== s.catalog.work) continue;
    const batch = s.batches.find(b => inputKey(key) === inputKey(b.key));
    const reading = s.readings.find((r): r is ListingReading =>
      "results" in r && inputKey(r.key.input) === inputKey(key) && r.key.assistance.kind === "off");
    if (!batch || !reading || !matchesBatch(batch, reading)) continue;
    for (const row of reading.results) {
      const release = row.listing, provider = providers.get(release), identity = known.get(release)?.identity;
      if (!provider || excluded.has(release) || (identity && identities.has(identity))) continue;
      const listing = batch.listings.find(l => l.id === release)!;
      const match = offered(s, row, listing.bytes ?? 0, key.format, observation.policy);
      // An assigned batch is already being inspected for playback. Its
      // remaining alternatives can be considered after publication.
      if (!match || s.assignments?.some(a => inputKey(a.key) === inputKey(key) && match.items.includes(a.item))) continue;
      choices.push({ ...match, key, release, provider, identity, revision: listing.source.revision });
    }
  }
  const result: ReuseCandidate[] = [];
  for (const { difference, provider, identity, ...candidate } of choices.sort((a, b) =>
    a.difference - b.difference || compareId(a.release, b.release) || compareId(inputKey(a.key), inputKey(b.key)))) {
    const scopes = candidate.items.map(item => scope(provider, item));
    if (excluded.has(candidate.release) || (identity && identities.has(identity)) || scopes.some(k => used.has(k))) continue;
    scopes.forEach(k => used.add(k));
    result.push(candidate);
    skip(candidate.release, identity);
    if (result.length === limit) break;
  }
  return result;
}
