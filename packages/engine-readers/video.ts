import type { Catalog, Citation, Field, Term, Terms } from "../engine/values/evidence";
import { words, type Match, type Source } from "../engine/values/reading";

export const videoFields: Field[] = [
  { key: "cut", values: "name", evidence: "label", use: ["identity", "join"] },
  { key: "resolution", values: "name", evidence: "either", use: ["quality"] },
  ...["source", "proper", "source-resolution", "unlabeled-resolution"].map((key): Field =>
    ({ key, values: "name", evidence: "label", use: ["quality"] })),
  ...["resolution", "codec", "language", "range"].map((field): Field =>
    ({ key: "probe-" + field, values: "name", evidence: "observed", use: ["quality"] })),
];

const patterns: readonly [RegExp, string, string][] = [
  [/\bweb(?:dl|rip)?\b/, "source", "web"],
  [/\b(?:blu ?ray|bd(?:rip|remux)|brrip)\b/, "source", "bluray"],
  [/\bhdtv\b/, "source", "hdtv"],
  [/\bdvd(?:rip)?\b/, "source", "dvd"],
  [/\b(?:hd)?cam(?:rip)?\b/, "source", "cam"],
  [/\b(?:proper|repack)\b/, "proper", "yes"],
  [/\bdirector(?:s| s)? cut\b/, "cut", "director"],
  [/\bextended\b/, "cut", "extended"],
  [/\btheatrical\b/, "cut", "theatrical"],
  [/\buncut\b/, "cut", "uncut"],
  [/\bunrated\b/, "cut", "unrated"],
  [/\bfinal cut\b/, "cut", "final"],
  [/\bnormal (?:edition|cut)\b/, "cut", "normal"],
];

// A name like "Madame Web" is not evidence of a WEB release. Parse the
// remaining labels, including parent directories of individual episodes.
function labelsIn(catalog: Catalog, raw: string): Term[] {
  let text = " " + words(raw) + " ";
  const names = catalog.groups.flatMap(group => group.names).map(words).sort((a,b) => b.length - a.length);
  for (const name of names) if (name) text = text.replaceAll(" " + name + " ", " ");
  const terms: Term[] = patterns.filter(([pattern]) => pattern.test(text)).map(([, k, v]) => [k, v]);
  // Read an explicit named cut after the title, year or technical labels.
  // Never interpolate the requested cut into a matcher. "Richard Donner Cut"
  // cannot satisfy a request for just "Donner" or for an unlabeled version.
  if (/\bcut\b/.test(text)) {
    for (const segment of text.split(/\b(?:\d{4}|\d{3,4}p|web(?: dl|rip)?|blu ?ray)\b/)) {
      for (const prefix of segment.split(/\bcut\b/).slice(0,-1)) {
        const name = prefix.trim().replace(/^the /, "").replace(/ s$/, "");
        if (/^directors?$/.test(name)) continue;
        if (/^\p{L}+(?: \p{L}+){0,3}$/u.test(name)) terms.push(["cut",name]);
      }
    }
  }
  for (const [size] of text.matchAll(/\b\d{3,4}p\b/g)) terms.push(["resolution", size]);
  return terms;
}

export function describeVideo(catalog: Catalog, source: Source, matches: Match[], extra: Terms = []) {
  const cites: Citation[] = [];
  const labels = labelsIn(catalog, source.text);
  const context = source.release;
  if (context) {
    const inherited = labelsIn(catalog, context.title);
    if (inherited.length) cites.push({kind: "text", span: {text: {in:"release"}, start:0, end:context.title.length}});
    labels.push(...inherited);
    if (context.listing) for (const term of context.listing.labels) {
      if (!["resolution","source","proper","cut"].includes(term[0])) continue;
      cites.push({kind:"label", listing:context.listing.id, field:term[0]});
      labels.push(term);
    }
  }
  const fields = new Map<string, string>();
  for (const [key, value] of [...labels, ...source.terms]) {
    if (!["resolution","source","proper","cut"].includes(key)) continue;
    if (fields.has(key) && fields.get(key) !== value)
      return {issue:"contradictory-labels" as const, cites};
    fields.set(key, value);
  }
  // A release with no edition is normal. A requested alternate may still
  // appear in the member name, so leave an unlabeled listing open until then.
  const alternate = catalog.items.some(item => item.identity.some(([key, value]) => key === "cut" && value !== "normal"));
  if (!fields.has("cut") && (source.file || !alternate)) fields.set("cut", "normal");
  const origin = fields.get("source"), resolution = fields.get("resolution");
  if (origin !== undefined && !patterns.some(([, key, value]) => key === "source" && value === origin))
    return {issue:"contradictory-labels" as const, cites};
  // These are derived from one consistent set of labels. A supplied pair
  // cannot override the real source or claim that its label was missing.
  if (source.terms.some(([key]) => key === "source-resolution" || key === "unlabeled-resolution"))
    return {issue:"contradictory-labels" as const, cites};
  if (resolution) {
    if (origin) fields.set("source-resolution", origin + "/" + resolution);
    else fields.set("unlabeled-resolution", resolution);
  }
  return {matches, inferred:[...extra, ...fields], cites};
}

const playable = /\.(?:mkv|mp4|m4v|avi|mov|ts)$/i;

// Only an opaque filename can inherit identity. A competing video or a
// sample directory makes the parent inconclusive. Keep the original offsets.
export function videoName(source: Source) {
  const text = source.text;
  const base = text.split(/[\\/]/).pop()!;
  const start = text.length - base.length;
  if (!source.file) return {name:base, offset:start, inherited:false};
  if (!playable.test(base) || /(?:^|[\\/])(?:extras?|samples?|trailers?|previews?)[\\/]/i.test(text)) return;
  if (!start || !/^(?:[a-f0-9]{24,64}|movie|video|feature)\.[^.]+$/i.test(base))
    return {name:base, offset:start, inherited:false};
  if (!source.release || source.release.files.some(f=>f.index!==source.file!.index && playable.test(f.path))) return;
  const name = text.slice(0,start-1).split(/[\\/]/).pop()!;
  if (/(?:^|[ ._-])(?:complete|pack|batch|collection|extras?|sample|trailer|preview)(?:$|[ ._-])/i.test(name)) return;
  return {name, offset:start-1-name.length, inherited:true};
}
