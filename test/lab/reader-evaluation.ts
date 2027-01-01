import { isDeepStrictEqual } from "node:util";
import type { Bundle, Listing, Prospect, Some } from "../../packages/engine/values/evidence";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { corpus } from "./reader-corpus";

// Score only the registered readers. The catalog is supplied, so successful
// interpretations say nothing about provider retrieval or actual publication.
function describe(format: string, rows: readonly (Prospect | Bundle)[]) {
  return rows.map(row => {
    const c = row.coverage;
    const coverage = c.kind === "whole" ? "" : c.kind === "unknown" ? "unknown" :
      c.parts.map(p => p.position).join(",") + "/" + (c.end.kind === "open" ? "?" : c.end.total);
    const identity = row.edition.filter(([key]) => key === "performance" || (key === "cut" && format === "movie")).map(([,v]) => v);
    return [row.item,coverage,...identity].filter(Boolean).join(" ");
  }).sort();
}

export function assessReaders() {
  const totals: Record<string, { matches: number; withheld: number; missed: number; falsePositive: number }> = {};
  const errors: { stage: string; title: string; expected: string[]; actual: string[] }[] = [];
  function score(stage: string, title: string, expected: string[], actual: string[]) {
    const counts = totals[stage] ??= { matches: 0, withheld: 0, missed: 0, falsePositive: 0 };
    if (isDeepStrictEqual(actual, [...expected].sort())) {
      if (expected.length) counts.matches++;
      else counts.withheld++;
    } else {
      if (actual.length) counts.falsePositive++;
      else counts.missed++;
      errors.push({ stage, title, expected, actual });
    }
  }
  for (const { context: {format,catalog}, examples } of corpus) {
    const {reader,readerVersion,schema} = registrationFor(format);
    const basis = { format, work:catalog.work, catalog:catalog.revision, schema, reader:readerVersion, revision:"1" };
    const listing = (title: string, i: number): Listing => ({
      id:String(i), title, revision:"1", foundBy:[{ via:"manual", source:"fixture" }], labels:[],
    });
    const listings: Some<Listing> = [listing(examples[0][0],0),
      ...examples.slice(1).map(([title],i) => listing(title,i+1))];
    const {results} = reader.readListings({catalog,listings,key:{...basis,kind:"listings",batch:"fixture"}});
    for (const [i, [title,expected,path,declared]] of examples.entries()) {
      const listing = listings[i]!;
      const row = results.find(r => r.listing === listing.id);
      if (!row) throw Error("Reader omitted listing " + title);
      score(format + " listings", title, expected, describe(format, row.prospects));
      if (!path) continue;
      const [first,...others] = typeof path==="string" ? [path] as const : path;
      const entry=(path:string,index:number)=>({index,path,bytes:1024,properties:[],tracks:[]});
      const files = reader.readFiles({catalog,listing,title,neighbors:listings.filter(l=>l.id!==listing.id),
        key:{...basis,kind:"files",release:listing.id,stage:"declared"},
        files:[entry(first,0),...others.map((p,i)=>entry(p,i+1))]});
      score(format + " files", first, declared ?? expected, describe(format, files.bundles));
    }
  }
  return { totals, errors };
}

if (import.meta.main) console.log(JSON.stringify(assessReaders(),null,2));
