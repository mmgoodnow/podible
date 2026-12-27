import type { Catalog, Field, LabelEvidence, NumberTable, Term } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { hasName, identityFields, profile, reader, type Match, type Source } from "../engine/values/reading";

const fields: Field[] = [
  ...identityFields("spoken", "language"),
  { key: "resolution", values: "name", evidence: "either", use: ["quality"] },
  { key: "source", values: "name", evidence: "either", use: ["quality"] },
  { key: "proper", values: "name", evidence: "label", use: ["quality"] },
  ...["resolution", "codec", "language", "range", "cut", "source-resolution"].map((field): Field =>
    ({ key: "probe-" + field, values: "name", evidence: "observed", use: ["quality"] })),
];

function lookup(tables: readonly NumberTable[], label: string, source: Source, start: number, end: number): LabelEvidence {
  const same = (row: string) => /^\d+$/.test(label) && /^\d+$/.test(row)
    ? Number(row) === Number(label) : row.toUpperCase() === label.toUpperCase();
  return {
    printed: { text: source.ref, start, end },
    possibilities: tables.flatMap(t => t.rows.filter(row => same(row.label)).map(row => ({ table: t.id, ...row }))),
  };
}

function episodes(catalog: Catalog, source: Source) {
  const text = source.text;
  const name = text.split(/[\\/]/).pop()!;
  if (/(?:^|[ ._-])(?:sample|trailer|preview)(?:[ ._-]|$)/i.test(name)) return "extra-or-archive";
  if (source.file && !/\.(?:mkv|mp4|m4v|avi|mov|ts)$/i.test(name)) return "extra-or-archive";
  const groups = catalog.groups.filter(g => g.names.some(n => hasName(text, n)));
  if (!groups.length) return "unknown-title";
  const scoped = groups.filter(g => g.scope === "run");
  const tables = catalog.numbers.filter(t => (scoped.length ? scoped : groups).some(g => g.id === t.group));
  const aired = catalog.numbers.filter(t => t.scheme === "aired" || t.scheme === "special");
  const overall = catalog.numbers.filter(t => t.scheme === "series" || t.scheme === "release");
  const inferred: Term[] = [];
  const resolution = /(?:^|[ ._(-])(\d{3,4}p)(?:[ ._)-]|$)/i.exec(name)?.[1];
  if (resolution) inferred.push(["resolution", resolution.toLowerCase()]);
  if (/(?:^|[ ._(-])(?:proper|repack)(?:[ ._)-]|$)/i.test(name)) inferred.push(["proper", "yes"]);
  const matches: Match[] = [];
  const add = (first: LabelEvidence, second?: LabelEvidence) => {
    const possible = first.possibilities.filter(a => !second || second.possibilities.some(b => b.subject === a.subject));
    const ids = [...new Set(possible.map(p => p.subject))];
    if (ids.length !== 1) return ids.length ? "ambiguous-number" : "contradictory-labels";
    const subject = ids[0]!;
    if (scoped.length && !scoped.some(g => g.subjects.includes(subject))) return "contradictory-labels";
    if (!matches.some(m => m.subject === subject))
      matches.push({ subject, identification: { labels: second ? [first, second] : [first], matches: ids } });
  };

  // A pack folder may name the full season. Only the individual basename
  // can establish that a particular member contains multiple episodes.
  for (const token of name.matchAll(/S(\d{1,3})E(\d{1,4})(?:(-?)E(\d{1,4}))?/gi)) {
    const start = text.length - name.length + token.index!, end = start + token[0].length;
    const first = Number(token[2]), last = Number(token[4] ?? token[2]);
    if (last < first || (last - first >= catalog.subjects.length && token[3] === "-")) return "contradictory-labels";
    // S01E02 - 014 labels one episode twice. Only an explicit -E marks a range.
    const paired = /^\s*-\s*(\d{1,4})(?![0-9p])/i.exec(text.slice(end));
    if (paired && !overall.length) return "missing-evidence";
    const second = paired
      ? lookup(overall, paired[1]!, source, end + paired[0].length - paired[1]!.length, end + paired[0].length)
      : undefined;
    const episodes = token[3] === "-" ? Array.from({ length: last - first + 1 }, (_, i) => first + i)
      : [...new Set([first, last])];
    for (const ep of episodes) {
      const label = "S" + token[1]!.padStart(2, "0") + "E" + String(ep).padStart(2, "0");
      const issue = add(lookup(aired, label, source, start, end), second);
      if (issue) return issue;
    }
  }
  // A season label in a listing is only a prospect. An individual file
  // must still identify its episodes, even inside a season-named directory.
  if (!source.file && !matches.length) {
    const seasons = [...name.matchAll(/(?:^|[ ._(\[-])(s(?:eason[ ._-]*)?(\d{1,3}))(?=$|[ ._)\]-])/gi)];
    if (seasons.length > 1) return "ambiguous-number";
    const pack = seasons[0];
    if (pack) {
      const end = text.length - name.length + pack.index! + pack[0].length;
      if (/^[ ._-]+(?:e(?:p(?:isode)?)?[ ._-]*)?\d{1,4}(?![\dp])/i.test(text.slice(end)))
        return "ambiguous-number";
      const prefix = "S" + pack[2]!.padStart(2, "0") + "E";
      const labels = new Set(aired.flatMap(t => t.rows.map(r => r.label.toUpperCase())
        .filter(label => label.startsWith(prefix) && /^\d+$/.test(label.slice(prefix.length)))));
      if (!labels.size) return "missing-evidence";
      for (const label of labels) {
        const issue = add(lookup(aired, label, source, end - pack[1]!.length, end));
        if (issue) return issue;
      }
    }
  }
  if (!matches.length) {
    const number = /(?:^|\s-\s)(\d{1,4})(?![\dp]|\.\d)/i.exec(name);
    if (!number) return "missing-evidence";
    const end = text.length - name.length + number.index + number[0].length;
    const scheme = scoped.length ? tables.filter(t => t.scheme === "local") : overall;
    const issue = add(lookup(scheme, number[1]!, source, end - number[1]!.length, end));
    if (issue) return issue;
  }
  return { matches, inferred };
}

export const tv: Registration = {
  format: "tv", fields, schema: "1", readerVersion: "tv-3",
  defaults: { default: profile("resolution", ["1080p", "720p"]) },
  reader: reader("tv", fields, episodes),
};
