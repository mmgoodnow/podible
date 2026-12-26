import type { Field, Term } from "../engine/values/evidence";
import type { Registration } from "../engine/values/family";
import { identityFields, profile, reader, titles } from "../engine/values/reading";

const fields: Field[] = [
  ...identityFields("year", "cut", "spoken", "language"),
  { key: "resolution", values: "name", evidence: "either", use: ["quality"] },
  { key: "source", values: "name", evidence: "either", use: ["quality"] },
];

export const movie: Registration = {
  format: "movie", fields, schema: "1", readerVersion: "movies-1",
  defaults: { default: profile("resolution", ["1080p", "720p"]) },
  reader: reader("movie", fields, (catalog, source) => {
    const name = source.text.split(/[\\/]/).pop()!;
    if (/(?:^|[ ._-])(?:sample|trailer|preview)(?:[ ._-]|$)/i.test(name)) return "extra-or-archive";
    if (source.file && !/\.(?:mkv|mp4|m4v|avi|mov|ts)$/i.test(name)) return "extra-or-archive";
    if (/\bS\d{1,3}E\d{1,4}/i.test(name)) return "wrong-identity";
    const matches = titles(catalog, name);
    if (!matches.length) return "unknown-title";
    const inferred: Term[] = [];
    const year = /(?:^|[ ._(-])((?:19|20)\d\d)(?:[ ._)-]|$)/.exec(name)?.[1];
    if (year) inferred.push(["year", year]);
    const resolution = /(?:^|[ ._(-])(\d{3,4}p)(?:[ ._)-]|$)/i.exec(name)?.[1];
    if (resolution) inferred.push(["resolution", resolution.toLowerCase()]);
    return { matches, inferred };
  }),
};
