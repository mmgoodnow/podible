import type { Field, Term } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { hasName, identityFields, positions, profile, reader, titles } from "../engine/values/reading";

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

function books(format: "audiobook" | "ebook", containers: [string, ...string[]]): Registration {
  const fields: Field[] = [
    ...identityFields("author", "spoken"),
    ...identityFields("language", "narrator", "performance").map(field => ({ ...field, use: ["identity", "join"] as const })),
    { key: "container", values: [ [containers[0]], ...containers.slice(1).map(v => [v] as const) ],
      evidence: "either", use: ["quality", "join"] },
  ];
  return {
    format, fields, schema: "1", readerVersion: "books-2", defaults: { default: profile("container", containers.slice(0, 2)) },
    ...(format === "audiobook" && { playback: "gap-free", source: "audio" }),
    reader: reader(format, fields, (catalog, source) => {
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
      const container = source.file ? filename.split(".").pop()!.toLowerCase()
        : containers.find(ext => hasName(filename, ext));
      if (container && !containers.includes(container)) return "wrong-identity";
      const inferred: Term[] = container ? [["container", container]] : [];
      const text = part ? source.text : filename;
      for (const [k, v] of catalog.subjects.flatMap(s => s.properties)) {
        if (["author", "performance", "narrator"].includes(k) && hasName(text, v)) inferred.push([k, v]);
      }
      if (format === "audiobook" && ["graphicaudio", "graphic audio", "dramatized"].some(name => hasName(text, name))) {
        inferred.push(["performance", "dramatized"]);
      }
      if (part) {
        const credit = /\b(?:narrated by|read by|narrator:?)\s+(.+?)(?=\s+(?:parts?|pts?|m4b|mp3|m4a|mp4)\b|$)/i
          .exec(filename.replace(/[._]/g, " "));
        if (credit) inferred.push(["narrator", credit[1]!.trim()]);
      }
      return { matches, inferred, part };
    }, ["performance", "narrator"]),
  };
}

export const audiobook = books("audiobook", ["m4b", "mp3", "m4a", "mp4"]);
export const ebook = books("ebook", ["epub", "pdf"]);
