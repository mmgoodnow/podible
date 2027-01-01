import type { Citation, Field, Term, Terms } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { hasName, identityFields, positions, profile, reader, titles, words } from "../engine/values/reading";

function partNumber(label: string) {
  if (/^\d+$/.test(label)) return Number(label);
  // Only interpret canonical Roman numerals following a part or volume marker.
  const digits = label.toUpperCase();
  if (!/^M{0,3}(CM|CD|D?C{0,3})(XC|XL|L?X{0,3})(IX|IV|V?I{0,3})$/.test(digits)) return NaN;
  const values: Record<string, number> = { I:1, V:5, X:10, L:50, C:100, D:500, M:1000 };
  return [...digits].reduce((n, d, i) => n + (values[d] < values[digits[i + 1]] ? -values[d] : values[d]), 0);
}

const partLabel = /\b(?:parts?|pts?|vol(?:ume)?s?)\s*[-:#]?\s*(\d+|[ivxlcdm]+)(?:\s*[-–—]\s*(\d+|[ivxlcdm]+))?(?:\s+of\s+(\d+|[ivxlcdm]+))?\b/i;

function parts(filename: string) {
  if (/\b(?:parts?|pts?|vol(?:ume)?s?)\.?\s*\d+\.\d+/i.test(filename)) return "missing-evidence";
  const name = filename.replace(/[._()[\]]/g, " ");
  const label = partLabel.exec(name)
    ?? /\b(\d+)\s*[-–—]\s*(\d+)\s+of\s+(\d+)\b/i.exec(name);
  const count = /\b(\d+)\s+of\s+(\d+)\b/i.exec(name);
  if (!label && !count) return /\b(?:parts?|pts?|vol(?:ume)?s?)\b/i.test(name) ? "missing-evidence" : undefined;
  if (label) {
    const rest = name.slice(label.index + label[0].length);
    if (/^\s*(?:[&+,]|and\b|of\b)/i.test(rest) || partLabel.test(rest)) return "missing-evidence";
  }
  const first = partNumber(label?.[1] ?? count![1]);
  const last = label?.[2] ? partNumber(label[2]) : first;
  const total = label?.[3] ?? count?.[2];
  if (count && Number(count[1]) !== last) return "inconsistent-parts";
  return positions(first, last, total === undefined ? undefined : partNumber(total)) ?? "inconsistent-parts";
}

const languages = [
  ["english","en"], ["eng","en"], ["spanish","es"], ["french","fr"], ["german","de"],
  ["italian","it"], ["portuguese","pt"], ["japanese","ja"], ["dutch","nl"],
] as const;

// Keep the original punctuation around the title so "1-3" and "1.3" stay distinct.
// Markers inside the title itself never describe its release or its parts.
function titleContext(text: string, names: readonly string[]) {
  const tokens = [...text.matchAll(/[\p{L}\p{M}\p{N}]+/gu)];
  const normalized = tokens.map(t => words(t[0]));
  for (const name of names.map(words).filter(Boolean).sort((a,b) => b.length-a.length)) {
    const sequence = name.split(" ");
    const start = normalized.findIndex((_, i) => sequence.every((word, j) => normalized[i+j] === word));
    if (start === -1) continue;
    const last = tokens[start + sequence.length - 1]!;
    return { before:text.slice(0,tokens[start]!.index), after:text.slice(last.index! + last[0].length) };
  }
}

function authorNames(author: string) {
  const name = words(author);
  const tokens = name.split(" ");
  if (tokens.length === 1) return [name];
  const family = tokens.pop()!, given = tokens.join(" ");
  // Compact only adjacent initials already present in the catalog credit.
  const compact = given.replace(/(?<!\S)\p{L}(?: \p{L})+(?!\S)/gu, run => run.replaceAll(" ", ""));
  return [...new Set([given, compact])].flatMap(first => [first + " " + family, family + " " + first]);
}

// Remove only recognized release information. A tag at one end of the text
// cannot hide a longer title or an unexpected credit at the other end.
function titleRemainder(text: string) {
  const stripped = text.replace(/[\[(][^\]()\[]*(?:\bbook\s*|#)\d+[^\]()\[]*[\])]/gi, " ")
    .replace(/[._]/g, " ").replace(partLabel, " ");
  return words(stripped)
    .replace(/\b(?:\d+\s*kbps|(?:19|20)\d{2}|audio ?book|e ?book|m4[ab]|mp3|mp4|pdf|epub|aac|audible)\b/g, " ")
    .replace(/\b(?:unabridged|abridged|graphic ?audio|ga|full cast|dramati[sz]ed|complete|\d+ of \d+)\b/g, " ")
    .replace(/\b(?:edition \d+|\d+(?:st|nd|rd|th) edition|revised|expanded|illustrated|annotated|adaptation|retelling|translation|remastered)\b/g, " ")
    .split(" ").filter(word => word && !languages.some(([label]) => word === label)).join(" ");
}

// A title can be a prefix of a different work, including another work by the
// same author. Check the words immediately on *both* sides of the title.
function titleBoundary(before: string, after: string, author: string) {
  const names = authorNames(author);
  const prefix = titleRemainder(before), suffix = titleRemainder(after);
  if (prefix && !names.some(name => (" " + prefix).endsWith(" " + name))) return false;
  if (!suffix || /^(?:narrated by|read by|narrator|translated by|adapted by)\b/.test(suffix)) return true;
  return names.some(name => (suffix+" ").startsWith(name+" ") ||
    (suffix.replace(/^(?:by|written by|author) /, "")+" ").startsWith(name+" "));
}

// Work names can contain words like "English" or "Abridged". Only the
// remaining release text can attest to the properties of this particular copy.
function credits(text: string, names: readonly string[], audio: boolean, multipart: boolean): Term[] {
  let rest = " " + words(text) + " ";
  for (const name of [...names].sort((a,b) => b.length-a.length)) rest = rest.replace(" " + words(name) + " ", " ");
  const found: Term[] = [];
  for (const [label, code] of languages) if (hasName(rest, label)) found.push(["language", code]);
  for (const [, number] of rest.matchAll(/\bedition (\d+)\b/g)) found.push(["edition", number!]);
  for (const [, number] of rest.matchAll(/\b(\d+)(?:st|nd|rd|th) edition\b/g)) found.push(["edition", number!]);
  for (const label of ["revised", "expanded", "illustrated", "annotated", "adaptation", "retelling", "translation", "remastered"])
    if (hasName(rest, label)) found.push(["variant", label]);
  for (const [, role, name] of rest.matchAll(/\b(narrated by|read by|narrator|translated by|adapted by) (.+?)(?= (?:(?:19|20)\d{2}|parts?|pts?|vol(?:ume)?s?|narrated by|read by|narrator|translated by|adapted by|edition|m4b|mp3|m4a|mp4|epub|pdf|abridged|unabridged|graphic ?audio|dramati[sz]ed)\b| $)/g)) {
    const field = role === "translated by" ? "translator" : role === "adapted by" ? "adapter" : "narrator";
    if ((audio || field !== "narrator") && !/^(?:unknown|unspecified|various|n a|tbd)$/.test(name!)) found.push([field,name!]);
  }
  if (audio) {
    for (const label of ["abridged", "unabridged"]) if (hasName(rest, label)) found.push(["abridgement", label]);
    if (["graphicaudio","graphic audio","dramatized","dramatised"].some(label => hasName(rest,label)) ||
      (multipart && hasName(rest,"ga")))
      found.push(["performance","dramatized"]);
    else if (found.some(([key]) => key === "narrator")) found.push(["performance","narrated"]);
  }
  return found;
}

// A page-dependent rendition identifies a specific presentation. The same
// illustrated edition in two containers does not establish the same layout.
function pageLayout(text:string, terms:Terms) {
  const markers = ["illustrated", "illustrations", "fixed layout", "layout dependent", "facsimile", "scanned",
    "cookbook", "cook book", "graphic novel", "comic", "comics", "manga", "art book", "picture book"];
  return markers.some(label=>hasName(text,label)) || terms.some(([key,value])=>
    key==="layout" && !["reflowable","prose"].includes(words(value)));
}

function books(format: "audiobook" | "ebook", containers: [string, ...string[]]): Registration {
  const fields: Field[] = [
    ...identityFields("author", "spoken", "translator", "adapter", "translation", "adaptation", "variant"),
    ...(format === "ebook" ? identityFields("layoutFormat") : []),
    ...identityFields("language", "edition", ...(format === "audiobook" ? ["narrator", "performance", "abridgement"] : []))
      .map(field => ({ ...field, use: ["identity", "join"] as const })),
    { key: "container", values: [ [containers[0]], ...containers.slice(1).map(v => [v] as const) ],
      evidence: "either", use: ["quality", "join"] },
  ];
  const interpret = reader(format, fields, (catalog, source) => {
    // A listing can use a slash between tags such as [English / MP3].
    // Directory semantics apply only to a member of a release.
    const filename = source.file ? source.text.split(/[\\/]/).pop()! : source.text;
    if (/(?:^|[ ._-])(?:sample|preview|trailer)(?:[ ._-]|$)/i.test(filename)) return "extra-or-archive";
    const names = [...catalog.groups.flatMap(g => g.names), ...catalog.subjects.flatMap(s => s.titles)];
    const title = titleContext(filename, names);
    const part = format === "audiobook" ? parts(title ? title.before + " " + title.after : filename) : undefined;
    if (typeof part === "string") return part;
    const folder = source.text.slice(0, source.text.length - filename.length);
    if (format === "audiobook" && folder && !part && parts(folder)) return "missing-evidence";
    // A pack may supply the work for simply numbered members. A different
    // named work in that folder cannot inherit the pack's identity.
    const numbered = /^(?:parts?|pts?|vol(?:ume)?s?)\b|^\d+\s+of\s+\d+/i.test(filename);
    const context = title ?? (part && numbered ? titleContext(folder, names) : undefined);
    if (!context) return "unknown-title";
    const matches = titles(catalog, part && numbered ? source.text : filename);
    const authors = catalog.subjects.filter(s => matches.some(m => m.subject === s.id))
      .flatMap(s => s.properties.filter(([key]) => key === "author"));
    if (authors.length && !authors.some(([, name]) => titleBoundary(context.before, context.after, name)))
      return "missing-evidence";
    const advertised = containers.filter(ext => hasName(filename, ext));
    const container = source.file ? filename.split(".").pop()!.toLowerCase()
      : advertised.length === 1 ? advertised[0] : undefined;
    if (container && !containers.includes(container)) return "wrong-identity";
    if (source.terms.some(([key, value]) => fields.some(f => f.key === key && f.use.includes("identity")) &&
        /^(?:unknown|unspecified|n a|tbd)$/.test(words(value)))) return "missing-evidence";
    const inferred: Term[] = container ? [["container", container]] : [];
    if (format === "ebook" && container && pageLayout(source.text,source.terms))
      inferred.push(["layoutFormat",container]);
    const text = part ? source.text : filename;
    for (const [k, v] of catalog.subjects.flatMap(s => s.properties)) {
      if (k === "author" ? authorNames(v).some(name => hasName(text, name)) :
        (k === "performance" || k === "narrator") && hasName(text, v)) inferred.push([k, v]);
    }
    for (const [key,value] of credits(text, names, format === "audiobook", !!part)) {
      if (!inferred.some(([k,v]) => k === key && words(v) === words(value))) inferred.push([key,value]);
    }
    return { matches, inferred, part };
  }, ["performance", "narrator"]);
  return {
    format, fields, schema: "1", readerVersion: "books-5", defaults: { default: profile("container", containers.slice(0, 2)) },
    ...(format === "audiobook" && { playback: "gap-free", source: "audio" }),
    reader: {
      readListings: interpret.readListings,
      readFiles(input) {
        const result = interpret.readFiles(input);
        const listing = input.listing;
        if (format !== "ebook" || !pageLayout(input.title,listing?.labels ?? [])) return result;
        // A caution on the release survives an uninformative file name. It
        // remains a label, never a probe of the downloaded bytes.
        const cite: Citation = listing && !pageLayout(input.title,[]) ?
          {kind:"label",listing:listing.id,field:"layout"} :
          {kind:"text",span:{text:{in:"release"},start:0,end:input.title.length}};
        return {...result,bundles:result.bundles.map(bundle=>{
          const container = bundle.quality.find(([key])=>key==="container");
          if (!container || bundle.edition.some(([key])=>key==="layoutFormat")) return bundle;
          return {...bundle,edition:[...bundle.edition,["layoutFormat",container[1]] as const],
            cites:[...bundle.cites,cite] as const};
        })};
      },
    },
  };
}

export const audiobook = books("audiobook", ["m4b", "mp3", "m4a", "mp4"]);
export const ebook = books("ebook", ["epub", "pdf"]);
