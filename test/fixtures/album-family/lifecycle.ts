import type { Catalog, Field, Term } from "@podible/engine/values/evidence";
import type { Registration } from "@podible/engine/values/family";
import { hasName, positions, profile, reader, titles } from "@podible/engine/values/reading";

export const albumRequest = { family: "album", catalogId: "sunburst" } as const;
const format = "album-track";
const work = "album:sunburst";
const subject = work + ":edition";
export const albumCatalog: Catalog = {
  work, revision: "1", numbers: [],
  groups: [{ id: work, scope: "work", names: ["Sunburst"], subjects: [subject],
    source: { provider: "fixture", revision: "1" }, properties: [] }],
  subjects: [{ id: subject, titles: ["Sunburst"], properties: [] }],
  items: [{ id: work + ":recording", subject, format, identity: [] }],
  searches: [{ id: "title", group: work, subjects: [subject], text: "Sunburst" }],
};

export const albumOffers = [
  { title: "Sunburst Tracks 1-2 of 3 M4B", path: "Sunburst Tracks 1-2 of 3.m4b" },
  { title: "Sunburst Track 3 of 3 M4B", path: "Sunburst Track 3 of 3.m4b" },
] as const;

const fields: Field[] = [
  { key: "performance", values: [["live"], ["studio"]], evidence: "either", use: ["identity", "join"] },
  { key: "container", values: [["m4b"], ["mp3"]], evidence: "either", use: ["quality", "join"] },
];

export const albumRegistration: Registration = {
  format, fields, source: "audio", playback: "require-end", readerVersion: "tracks-1", schema: "1",
  defaults: { default: profile("container", ["m4b", "mp3"]) },
  catalog: { family: albumRequest.family, entries: [{ catalogId: albumRequest.catalogId, catalog: albumCatalog }] },
  reader: reader(format, fields, (catalog, source) => {
    const name = source.text.split(/[\\/]/).pop()!;
    const matches = titles(catalog, name);
    if (!matches.length) return "unknown-title";
    const label = /\btracks?\s+(\d+)(?:-(\d+))?\s+of\s+(\d+)\b/i.exec(name);
    if (!label) return "missing-evidence";
    const part = positions(Number(label[1]), Number(label[2] ?? label[1]), Number(label[3]));
    if (!part) return "inconsistent-parts";
    const container = ["m4b", "mp3"].find(value => hasName(name, value));
    if (source.file && !container) return "wrong-identity";
    const inferred: Term[] = container ? [["container", container]] : [];
    for (const label of ["live", "studio"]) if (hasName(name,label)) inferred.push(["performance",label]);
    return { matches, part, inferred };
  }),
};
