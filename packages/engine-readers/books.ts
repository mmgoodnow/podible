import type { Citation, Field, Term, Terms } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { hasName, identityFields, positions, profile, reader, titles, words } from "../engine/values/reading";

function parts(filename: string) {
  if (/\b(?:parts?|pts?)\s+\d+\.\d+/i.test(filename)) return "missing-evidence";
  const name = filename.replace(/[._()[\]]/g, " ");
  const label = /\b(?:parts?|pts?)\s*[-:]?\s*(\d+)(?:\s*[-–—]\s*(\d+))?(?:\s+of\s+(\d+))?\b/i.exec(name)
    ?? /\b(\d+)\s*[-–—]\s*(\d+)\s+of\s+(\d+)\b/i.exec(name);
  const count = /\b(\d+)\s+of\s+(\d+)\b/i.exec(name);
  if (!label && !count) return;
  if (label && /^\s*(?:[&+,]|and\b)\s*(?:part\s*)?\d/i.test(name.slice(label.index + label[0].length)))
    return "missing-evidence";
  const first = Number(label?.[1] ?? count![1]);
  const last = label?.[2] ? Number(label[2]) : first;
  const total = label?.[3] ?? count?.[2];
  if (count && Number(count[1]) !== last) return "inconsistent-parts";
  return positions(first, last, total === undefined ? undefined : Number(total)) ?? "inconsistent-parts";
}

const languages = [
  ["english","en"], ["spanish","es"], ["french","fr"], ["german","de"],
  ["italian","it"], ["portuguese","pt"], ["japanese","ja"], ["dutch","nl"],
] as const;

// Work names can contain words like "English" or "Abridged". Only the
// remaining release text can attest to the properties of this particular copy.
function credits(text: string, names: readonly string[], audio: boolean): Term[] {
  let rest = " " + words(text) + " ";
  for (const name of [...names].sort((a,b) => b.length-a.length)) rest = rest.replace(" " + words(name) + " ", " ");
  const found: Term[] = [];
  for (const [label, code] of languages) if (hasName(rest, label)) found.push(["language", code]);
  for (const [, number] of rest.matchAll(/\bedition (\d+)\b/g)) found.push(["edition", number!]);
  for (const [, number] of rest.matchAll(/\b(\d+)(?:st|nd|rd|th) edition\b/g)) found.push(["edition", number!]);
  for (const label of ["revised", "expanded", "illustrated", "annotated", "adaptation", "retelling", "translation", "remastered"])
    if (hasName(rest, label)) found.push(["variant", label]);
  for (const [, role, name] of rest.matchAll(/\b(narrated by|read by|narrator|translated by|adapted by) (.+?)(?= (?:parts?|pts?|narrated by|read by|narrator|translated by|adapted by|edition|m4b|mp3|m4a|mp4|epub|pdf|abridged|unabridged|graphic ?audio|dramati[sz]ed)\b| $)/g)) {
    const field = role === "translated by" ? "translator" : role === "adapted by" ? "adapter" : "narrator";
    if ((audio || field !== "narrator") && !/^(?:unknown|unspecified|various|n a|tbd)$/.test(name!)) found.push([field,name!]);
  }
  if (audio) {
    for (const label of ["abridged", "unabridged"]) if (hasName(rest, label)) found.push(["abridgement", label]);
    if (["graphicaudio","graphic audio","dramatized","dramatised","full cast"].some(label => hasName(rest,label)))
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
    const filename = source.text.split(/[\\/]/).pop()!;
    if (/(?:^|[ ._-])(?:sample|preview|trailer)(?:[ ._-]|$)/i.test(filename)) return "extra-or-archive";
    const part = format === "audiobook" ? parts(filename) : undefined;
    if (typeof part === "string") return part;
    const folder = source.text.slice(0, source.text.length - filename.length);
    if (format === "audiobook" && folder && !part && parts(folder)) return "missing-evidence";
    // A pack may supply the work for simply numbered members. A different
    // named work in that folder cannot inherit the pack's identity.
    const numbered = /^(?:parts?|pts?)\b|^\d+\s+of\s+\d+/i.test(filename);
    const matches = titles(catalog, part && numbered ? source.text : filename);
    if (!matches.length) return "unknown-title";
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
      if (["author", "performance", "narrator"].includes(k) && hasName(text, v)) inferred.push([k, v]);
    }
    const names = [...catalog.groups.flatMap(g => g.names), ...catalog.subjects.flatMap(s => s.titles)];
    for (const [key,value] of credits(text, names, format === "audiobook")) {
      if (!inferred.some(([k,v]) => k === key && words(v) === words(value))) inferred.push([key,value]);
    }
    return { matches, inferred, part };
  }, ["performance", "narrator"]);
  return {
    format, fields, schema: "1", readerVersion: "books-3", defaults: { default: profile("container", containers.slice(0, 2)) },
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
