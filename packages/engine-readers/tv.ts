import type { Catalog, Field, LabelEvidence, NumberTable } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { hasName, identityFields, profile, reader, words, type Match, type Source } from "../engine/values/reading";

import { coordinatesIn } from "./episode-coordinates";
import { episodeNumber } from "./episode-numbers";
import { videoFields, describeVideo, videoName } from "./video";

const fields: Field[] = [
  ...identityFields("spoken", "language"), ...videoFields,
];

function lookup(tables: readonly NumberTable[], label: string, source: Source, start: number, end: number): LabelEvidence {
  const same = (row: string) => /^\d+$/.test(label) && /^\d+$/.test(row)
    ? Number(row) === Number(label) : row.toUpperCase() === label.toUpperCase();
  return {
    printed: { text: source.ref, start, end },
    possibilities: tables.flatMap(t => t.rows.filter(row => same(row.label)).map(row => ({ table: t.id, ...row }))),
  };
}

// Keep indices in the original string, even when folding accents or punctuation.
// Numbers and words like "Sample" in the show's own name are not release labels.
function withoutTitle(basename: string, names: readonly string[]) {
  const tokens = [...basename.matchAll(/[\p{L}\p{N}\p{M}]+/gu)].map(m =>
    ({ word: words(m[0]), start: m.index!, end: m.index! + m[0].length }));
  const titles = names.map(n => words(n).split(" ")).sort((a,b) => b.length - a.length);
  for (const title of titles) {
    const i = tokens.findIndex((_, i) => title.every((t,j) => t === tokens[i+j]?.word));
    if (i < 0) continue;
    const start = tokens[i].start, end = tokens[i+title.length-1].end;
    return { before: basename.slice(0,start), name: basename.slice(0,start) + " ".repeat(end-start) + basename.slice(end), titleEnd: end };
  }
  return { before: "", name: basename, titleEnd: undefined };
}

const mediaFile = /\.(?:mkv|mp4|m4v|avi|mov|ts)$/i;
const seasonTag = /(?<![\p{L}\p{N}])(?:s(?:eason[ ._-]*)?(\d{1,3})|(\d{1,3})(?:st|nd|rd|th)[ ._-]+season)(?![\p{L}\p{N}])/giu;
const seasonPrefix = (season: number) => "S" + String(season).padStart(2, "0") + "E";

function episodes(catalog: Catalog, source: Source) {
  const text = source.text;
  const member = videoName(source);
  if (!member) return "extra-or-archive";
  const {name:basename, offset, inherited} = member;
  // A localized season marker can directly follow the series name.
  const searchable = text.replace(/(?<=\p{Script=Han})(?=第[一二三四五六七八九十\d]+季)/gu," ");
  const namesIn = (names: readonly string[]) => names.flatMap(n => {
    // Also match an explicitly inverted article, as in "Orchard, The".
    if (/^the /i.test(n) && /,[ ._]+the\b/i.test(text)) return [n, n.slice(4) + ", The"];
    return [n];
  }).filter(n => hasName(searchable,n));
  const groups = catalog.groups.map(g => ({...g, names:namesIn(g.names)})).filter(g => g.names.length);
  if (!groups.length) return "unknown-title";
  const { before, name, titleEnd } = withoutTitle(basename, groups.flatMap(g => g.names));
  // A series name can be the tail of a different title ("Fear the ...").
  // Leave bracketed release groups and delimited prefixes intact.
  if (/(?:\p{Script=Latin}|&)[\s._]+$/u.test(before) || (titleEnd && /^['’]s\b/i.test(name.slice(titleEnd))))
    return "unknown-title";
  if (/(?:^|[ ._-])(?:sample|trailer|preview)(?:[ ._-]|$)|\.(?:7z|rar|zip|srt|ass|nfo|jpe?g|png)$/i.test(name)) return "extra-or-archive";
  // A longer title can contain the entire name of an earlier run. Keep
  // independent matches and ties, but do not count the same text twice.
  const named = groups.filter(g=>g.scope==="run").flatMap(group=>
    group.names.map(name=>({group,name:words(name)})));
  const scoped = named.filter(({name})=>!named.some(other=>other.name!==name && hasName(other.name,name)))
    .map(({group})=>group);
  const tables = catalog.numbers.filter(t => (scoped.length ? scoped : groups).some(g => g.id === t.group));
  const aired = catalog.numbers.filter(t => t.scheme === "aired" || t.scheme === "special");
  const coordinates = [...aired,...catalog.numbers.filter(t => t.scheme === "alternate")];
  const overall = catalog.numbers.filter(t => t.scheme === "series" || t.scheme === "release");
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
  const printed = coordinatesIn(name, !overall.length && !scoped.length);
  // A pack can supply the title for "S01E02.mkv", but never relabel a
  // different series named in the member.
  if (inherited) {
    const coordinate = printed[0];
    if (!titleEnd || printed.length !== 1 || coordinate.first !== coordinate.last) return "missing-evidence";
    const listed = coordinatesIn(source.release!.title, false);
    if (listed.some(c=>c.season!==coordinate.season || c.first!==coordinate.first || c.last!==coordinate.last))
      return "contradictory-labels";
  }
  const unnamed = source.file && titleEnd === undefined;
  const unlabelledPrefix = (end: number) => /^(?:[\s._#-]|\[[^\]]+\])*(?:e(?:p(?:isode)?)?[ ._-]*)?$/i.test(name.slice(0,end));
  if (unnamed && printed.length && !unlabelledPrefix(printed[0].start)) return "unknown-title";
  for (const token of printed) {
    const start = offset + token.start, end = offset + token.end;
    const { first, last, season, range } = token;
    if (last < first || (last - first >= catalog.subjects.length && range)) return "contradictory-labels";
    // S01E02 - 014 labels one episode twice. Dimensions and years in the
    // following episode title are not additional coordinates.
    const paired = /^\s*-\s*((?!(?:19|20)\d\d\b)\d{1,4})(?![\dpx×*])/i.exec(text.slice(end));
    if (paired && !overall.length) return "missing-evidence";
    const second = paired
      ? lookup(overall, paired[1]!, source, end + paired[0].length - paired[1]!.length, end + paired[0].length)
      : undefined;
    const episodes = range ? Array.from({ length: last - first + 1 }, (_, i) => first + i)
      : [...new Set([first, last])];
    for (const ep of episodes) {
      const label = seasonPrefix(season) + String(ep).padStart(2, "0");
      const issue = add(lookup(coordinates, label, source, start, end), second);
      if (issue) return issue;
    }
  }
  // A season label in a listing is only a prospect. An individual file
  // must still identify its episodes, even inside a season-named directory.
  if (!matches.length) {
    const seasons = [...name.matchAll(seasonTag)];
    if (seasons.length > 1) return "ambiguous-number";
    const pack = seasons[0];
    if (pack) {
      if (source.file || mediaFile.test(name)) return "missing-evidence";
      const end = offset + pack.index + pack[0].length;
      if (/^[ ._-]+(?:e(?:p(?:isode)?)?[ ._-]*)?\d{1,4}(?![\dp])/i.test(text.slice(end)))
        return "ambiguous-number";
      const prefix = seasonPrefix(Number(pack[1] ?? pack[2]));
      const labels = new Set(aired.flatMap(t => t.rows.map(r => r.label.toUpperCase())
        .filter(label => label.startsWith(prefix) && /^\d+$/.test(label.slice(prefix.length)))));
      if (!labels.size) return "missing-evidence";
      for (const label of labels) {
        const issue = add(lookup(aired, label, source, offset + pack.index, end));
        if (issue) return issue;
      }
    }
  }
  if (!matches.length) {
    const number = episodeNumber(name, titleEnd);
    if (!number) return "missing-evidence";
    if (unnamed && !unlabelledPrefix(number.start)) return "unknown-title";
    const scheme = scoped.length ? tables.filter(t => t.scheme === "local") : overall;
    if (scheme.length) {
      const issue = add(lookup(scheme, number.digits, source, offset + number.start, offset + number.end));
      if (issue) return issue;
    } else {
      // A single season directory can qualify an otherwise bare episode.
      // Do not inherit a series from the folder for a differently named file.
      if (!source.file || scoped.length || number.digits.length > 2 || !unlabelledPrefix(number.start))
        return "missing-evidence";
      const folder = text.slice(0,offset);
      const tags = [...folder.matchAll(seasonTag)];
      if (tags.length !== 1 || !/^[\\/]+$/.test(folder.slice(tags[0].index + tags[0][0].length)))
        return "missing-evidence";
      const label = seasonPrefix(Number(tags[0][1] ?? tags[0][2])) + number.digits.padStart(2, "0");
      const issue = add(lookup(coordinates, label, source, tags[0].index, offset + number.end));
      if (issue) return issue;
    }
  }
  return describeVideo(catalog, source, matches);
}

export const tv: Registration = {
  format: "tv", fields, schema: "1", readerVersion: "tv-7",
  defaults: { default: profile("resolution", ["1080p", "720p"]) },
  reader: reader("tv", fields, episodes),
};
