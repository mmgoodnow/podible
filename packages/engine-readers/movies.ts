import type { Field, Term } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { identityFields, profile, reader, titles, words } from "../engine/values/reading";

const fields: Field[] = [
  ...identityFields("year", "cut", "spoken", "language"),
  { key: "resolution", values: "name", evidence: "either", use: ["quality"] },
  { key: "source", values: "name", evidence: "either", use: ["quality"] },
  { key: "proper", values: "name", evidence: "label", use: ["quality"] },
  ...["resolution", "codec", "language", "range", "cut", "source-resolution"].map((field): Field =>
    ({ key: "probe-" + field, values: "name", evidence: "observed", use: ["quality"] })),
];

// Find whole titles using the same normalization as titles(). In a collision,
// a shorter name inside the shared title is still the same piece of evidence.
function occurrences(text: string, names: readonly string[]) {
  const spans: { start: number; end: number }[] = [];
  for (const name of names) {
    const title = words(name);
    if (!title) continue;
    const needle = " " + title + " ";
    for (let start = text.indexOf(needle); start >= 0; start = text.indexOf(needle, start + 1))
      spans.push({ start, end: start + needle.length });
  }
  return spans;
}

export const movie: Registration = {
  format: "movie", fields, schema: "1", readerVersion: "movies-3",
  defaults: { default: profile("resolution", ["1080p", "720p"]) },
  reader: reader("movie", fields, (catalog, source) => {
    const name = source.text.split(/[\\/]/).pop()!;
    if (/(?:^|[ ._-])(?:sample|trailer|preview)(?:[ ._-]|$)/i.test(name)) return "extra-or-archive";
    if (source.file && !/\.(?:mkv|mp4|m4v|avi|mov|ts)$/i.test(name)) return "extra-or-archive";
    if (/\bS\d{1,3}E\d{1,4}/i.test(name)) return "wrong-identity";
    const candidates = titles(catalog, name);
    if (!candidates.length) return "unknown-title";
    const matches = candidates.filter(({ subject }) => {
      const groups = catalog.groups.filter(g => g.subjects.includes(subject));
      const shared = groups.flatMap(g => g.ambiguousNames ?? []);
      if (!shared.length) return true;
      const text = " " + words(name) + " ";
      const ambiguous = occurrences(text, shared);
      if (!ambiguous.length) return true;
      const local = catalog.subjects.find(s => s.id === subject)!;
      return occurrences(text, [...local.titles, ...groups.flatMap(g => g.names)])
        .some(span => !ambiguous.some(a => a.start <= span.start && a.end >= span.end));
    });
    if (!matches.length) return "missing-evidence";
    const inferred: Term[] = [];
    const year = /(?:^|[ ._(-])((?:19|20)\d\d)(?:[ ._)-]|$)/.exec(name)?.[1];
    if (year) inferred.push(["year", year]);
    const resolution = /(?:^|[ ._(-])(\d{3,4}p)(?:[ ._)-]|$)/i.exec(name)?.[1];
    if (resolution) inferred.push(["resolution", resolution.toLowerCase()]);
    if (/(?:^|[ ._(-])(?:proper|repack)(?:[ ._)-]|$)/i.test(name)) inferred.push(["proper", "yes"]);
    return { matches, inferred };
  }),
};
