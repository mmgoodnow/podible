import type { Catalog, Citation, Coverage, Description, Field, FileEntry, FileInput, FileReading, Finding,
  Identification, Issue, Listing, ListingReading, Profile, Some, Term, Terms, TextRef } from "./evidence";
import type { Reader } from "./family";

// Pure constructors shared by the readers. Only the resulting evidence crosses to the engine.
export type Source = { text: string; ref: TextRef; terms: Terms; file?: FileEntry; release?: Pick<FileInput, "title" | "listing" | "files"> };
export type Match = { subject: string; identification?: Identification };
type Parts = { positions: Some<number>; total?: number };
export type Reading = { matches: readonly Match[]; inferred: Terms; part?: Parts; cites?: readonly Citation[] };
type Interpretation = Reading | Issue | { issue: Issue; cites: readonly Citation[] };

// A printed range is evidence for exactly these positions, including when
// they all refer to one physical member. A range alone never states an end.
export function positions(first: number, last = first, total?: number): Parts | undefined {
  if (!Number.isSafeInteger(first) || first < 1 || !Number.isSafeInteger(last) || last < first ||
      last - first >= 1000 || (total !== undefined && (!Number.isSafeInteger(total) || total < last))) return;
  const positions: [number, ...number[]] = [first];
  for (let i = first + 1; i <= last; i++) positions.push(i);
  return total === undefined ? { positions } : { positions, total };
}

export const words = (text: string) => text.normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase()
  .replace(/[^\p{L}\p{N}]+/gu, " ").trim();
export function hasName(text: string, name: string) {
  return !!words(name) && (" " + words(text) + " ").includes(" " + words(name) + " ");
}

export function titles(catalog: Catalog, text: string): Match[] {
  return catalog.subjects.filter(s => s.titles.some(t => hasName(text, t)) ||
    catalog.groups.some(g => g.subjects.includes(s.id) && g.names.some(n => hasName(text, n))))
    .map(s => ({ subject: s.id }));
}

export function profile(field: string, values: readonly string[]): Profile {
  return { tiers: values.map(value => [[field, value]]), prefer: [], exclude: [] };
}

export function identityFields(...keys: string[]): Field[] {
  return keys.map(key => ({ key, values: "name", evidence: "either", use: ["identity"] }));
}

function coverage<T>(description: Description, content: T, part: Reading["part"], groupKeys: readonly string[]): Coverage<T> {
  if (!part) return { kind: "whole", content };
  const [first, ...rest] = part.positions;
  const recording = description.edition.filter(([key]) => groupKeys.includes(key))
    .map(([key, value]) => [key, words(value)] as const).sort();
  return {
    kind: "parts", group: JSON.stringify([description.item, recording]),
    ...(groupKeys.length && {groupFacts:recording}),
    end: part.total
      ? { kind: "stated", basis: "count", total: part.total, cites: description.cites }
      : { kind: "open" },
    parts: [{ position: first, content }, ...rest.map(position => ({ position, content }))],
  };
}

function asSource(value: Listing | FileEntry): Source {
  if ("title" in value) return { text: value.title, terms: value.labels, ref: { in: "listing", id: value.id } };
  const terms: Term[] = [...value.properties];
  for (const track of value.tracks) {
    if (track.kind === "audio" && track.language) {
      terms.push(["spoken", track.language], ["language", track.language]);
    }
  }
  return { text: value.path, terms, ref: { in: "path", index: value.index }, file: value };
}

export function reader(format: string, fields: readonly Field[],
  parse: (catalog: Catalog, source: Source) => Interpretation, groupKeys: readonly string[] = []): Reader {
  function describe(catalog: Catalog, value: Listing | FileEntry, observed: boolean, release?: Source["release"]) {
    const source = asSource(value);
    if (release) source.release = release;
    const { text, ref } = source;
    const cites: [Citation, ...Citation[]] = [{ kind: "text", span: { text: ref, start: 0, end: text.length } }];
    const descriptions: Description[] = [];
    const unresolved: (Finding & { alternatives: [] })[] = [];
    const conflicts: (Finding & { item?: string })[] = [];
    const result = { descriptions, conflicts, unresolved, part: undefined };
    if (source.file && (source.file.bytes <= 0 || /(^[\\/]|^[A-Za-z]:|(?:^|[\\/])\.\.(?:[\\/]|$)|\0)/.test(text))) {
      conflicts.push({ reason: "unsafe-member", cites });
      return result;
    }
    const finding = parse(catalog, source);
    if (typeof finding !== "string" && finding.cites) cites.push(...finding.cites);
    const parsed = typeof finding !== "string" && "issue" in finding ? finding.issue : finding;
    if (typeof parsed === "string") {
      if (parsed === "ambiguous-number" || parsed === "missing-evidence" || parsed === "unknown-title") {
        unresolved.push({ reason: parsed, cites, alternatives: [] });
      } else conflicts.push({ reason: parsed, cites });
      return result;
    }
    const edition: Term[] = [], quality: Term[] = [], probes: Term[] = [];
    for (const field of fields) {
      const supplied = source.terms.filter(([name]) => name === field.key);
      const inferred = parsed.inferred.filter(([name]) => name === field.key);
      if (supplied.length && inferred.length && !supplied.some(([, v]) => inferred.some(([, w]) => words(v) === words(w)))) {
        conflicts.push({ reason: "contradictory-labels", cites });
        return result;
      }
      if (supplied.length) {
        if (ref.in === "listing") cites.push({ kind: "label", listing: ref.id, field: field.key });
        if (observed && ref.in === "path") cites.push({ kind: "probe", index: ref.index, field: field.key });
      }
      for (const v of new Set((supplied.length ? supplied : inferred).map(([, value]) => value))) {
        const term: Term = [field.key, v];
        if (field.use.includes("identity")) edition.push(term);
        if (field.use.includes("quality")) quality.push(term);
        if (observed && supplied.length) probes.push(term);
      }
    }
    for (const match of parsed.matches) {
      const subject = catalog.subjects.find(s => s.id === match.subject);
      if (!subject) continue;
      for (const item of catalog.items.filter(i => i.subject === subject.id && i.format === format)) {
        const expected = [...item.identity, ...subject.properties];
        const facts = [...edition, ...quality];
        if (expected.some(([k, v]) => facts.some(([key]) => key === k) &&
          !facts.some(([key, val]) => key === k && words(val) === words(v)))) {
          conflicts.push({ reason: "wrong-identity", item: item.id, cites });
          continue;
        }
        if (observed && item.identity.some(([k]) => !facts.some(([key]) => key === k))) {
          unresolved.push({ reason: "missing-evidence", cites, alternatives: [] });
          continue;
        }
        const id = JSON.stringify(["id" in value ? value.id : value.index, item.id]);
        descriptions.push({ id, item: item.id, edition, quality, observed: probes, cites,
          ...(match.identification && { identification: match.identification }) });
      }
    }
    if (!descriptions.length && !conflicts.length && !unresolved.length) {
      conflicts.push({ reason: "wrong-identity", cites });
    }
    return { ...result, part: parsed.part };
  }

  return {
    readListings(input) {
      const interpret = (listing: Listing): ListingReading["results"][number] => {
        const row = describe(input.catalog, listing, false);
        const prospects = row.descriptions.map(d => ({ ...d, coverage: coverage(d, "advertised" as const, row.part, groupKeys) }));
        return { listing: listing.id, prospects, unresolved: row.unresolved, conflicts: row.conflicts, leads: [] };
      };
      const [first, ...rest] = input.listings;
      return { key: { input: input.key, assistance: { kind: "off" } },
        results: [interpret(first), ...rest.map(interpret)] };
    },
    readFiles(input) {
      const bundles: FileReading["bundles"][number][] = [];
      const conflicts: FileReading["conflicts"][number][] = [];
      const unresolved: FileReading["unresolved"][number][] = [];
      for (const file of input.files) {
        const row = describe(input.catalog, file, input.key.stage === "observed", { title: input.title, listing: input.listing, files: input.files });
        const content = [{ index: file.index, role: "primary" }] as const;
        for (const d of row.descriptions) bundles.push({ ...d, coverage: coverage(d, content, row.part, groupKeys) });
        for (const finding of row.conflicts) conflicts.push({ ...finding, indices: [file.index] });
        unresolved.push(...row.unresolved);
      }
      return { key: { input: input.key, assistance: { kind: "off" } }, bundles, unresolved, conflicts };
    },
  };
}
