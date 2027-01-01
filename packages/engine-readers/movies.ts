import type { Field } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { identityFields, profile, reader, titles, words } from "../engine/values/reading";

import { videoFields, describeVideo, videoName } from "./video";

const fields: Field[] = [
  ...identityFields("year", "spoken", "language"), ...videoFields,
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
  format: "movie", fields, schema: "1", readerVersion: "movies-6",
  defaults: { default: profile("resolution", ["1080p", "720p"]) },
  reader: reader("movie", fields, (catalog, source) => {
    const member = videoName(source);
    if (!member) return "extra-or-archive";
    const {name, inherited} = member;
    if (/(?:^|[ ._-])(?:sample|trailer|preview)(?:[ ._-]|$)/i.test(name)) return "extra-or-archive";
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
    const year = /(?:^|[ ._(-])((?:19|20)\d\d)(?:[ ._)-]|$)/.exec(name)?.[1];
    if (inherited && (!year || !matches.some(m=>catalog.subjects.some(s=>s.id===m.subject &&
        s.properties.some(([k,v])=>k==="year" && v===year))))) return "missing-evidence";
    return describeVideo(catalog, source, matches, year ? [["year", year]] : []);
  }),
};
