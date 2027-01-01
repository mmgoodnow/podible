import { readFileSync, lstatSync, realpathSync } from "node:fs";
import { createHash } from "node:crypto";
import { resolve, relative, isAbsolute } from "node:path";
import { words } from "@podible/engine/values/reading";
import type { HistoricalCase } from "./capture-reader-cases";
import { replay, context, latency, type Input } from "./reader-replay";

const hash = (s:string) => createHash("sha256").update(s).digest("hex");
export function partition(title:string) {
  // Hold out whole works, across episodes, releases, files and book formats.
  return parseInt(hash(words(title)).slice(0,8),16)%5===0 ? "holdout" : "dev";
}

// Pair an import with a different work of the same format, preferring
// overlapping titles and authors. A contrast is a probe, not a human label.
export function pairs(rows: HistoricalCase[]) {
  const index = rows.map(c=>({c,title:words(c.title),words:new Set(words(c.title).split(" "))}));
  return index.map(({c,title,words:tokens})=>{
    let other: HistoricalCase|undefined, best = -1;
    for (const d of index) {
      if (c.format!==d.c.format || title===d.title || d.c.release===c.release) continue;
      const overlap = [...tokens].filter(t=>d.words.has(t)).length;
      const score = overlap + (c.author && c.author===d.c.author ? 2 : 0);
      if (score>best) { other=d.c; best=score; }
    }
    const candidates = other ? [c,other] : [c];
    if (parseInt(hash(c.release)[0],16)%2) candidates.reverse();
    return {input:{format:c.format,catalog:context(c),releases:candidates.map(({release,files})=>({title:release,files}))},
      linked:String(candidates.indexOf(c)), source:c.source, items:c.items};
  });
}

// A linked historical import is a useful positive, but a contrast drawn
// from another import is not a labelled negative. Score explicit judgements
// separately. An incorrect pick can also leave a good option on the table.
export type DecisionCase = {input:Input, acceptable:readonly string[]};
export function scoreDecisions(cases:readonly DecisionCase[], confirm?:Parameters<typeof replay>[2]) {
  let available=0, correctPicks=0, wrongPicks=0, correctAbstentions=0;
  let rescued=0, lost=0, calls=0, unusedSnatches=0, callsDespiteGoodChoice=0;
  for (const {input,acceptable} of cases) {
    if (acceptable.some(id=>!input.releases.some((_,i)=>String(i)===id))) throw Error("Unknown release label");
    const base=replay(input);
    const run=confirm ? replay(input,undefined,confirm) : base;
    const good=(id?:string)=>id!==undefined && acceptable.includes(id);
    if (acceptable.length) available++;
    if (good(run.selected)) correctPicks++;
    else if (run.selected!==undefined) wrongPicks++;
    else if (!acceptable.length) correctAbstentions++;
    if (!good(base.selected) && good(run.selected)) rescued++;
    if (good(base.selected) && !good(run.selected)) lost++;
    if (good(base.selected)) callsDespiteGoodChoice+=run.modelCalls;
    calls+=run.modelCalls;
    unusedSnatches+=run.inspections-Number(run.selected!==undefined);
  }
  const picks=correctPicks+wrongPicks;
  return {cases:cases.length,available,correctPicks,missed:available-correctPicks,wrongPicks,correctAbstentions,
    precision:picks ? correctPicks/picks : null,recall:available ? correctPicks/available : null,
    rescued,lost,calls,callsDespiteGoodChoice,unusedSnatches};
}

export function benchmark(rows:HistoricalCase[], split:"dev"|"holdout", repeat=3) {
  const group = rows.filter(c=>partition(c.title)===split);
  if (!group.length || !Number.isInteger(repeat) || repeat<1 || repeat>20) throw Error("Empty split or invalid repetitions");
  const cases = pairs(group);
  const zero = () => ({cases:0,recognized:0,filesRecognized:0,contrasts:0,contrastMatches:0,
    choseLinked:0,choseContrast:0,withheld:0,inspections:0,snatchesWithoutDownload:0,aliasCandidates:0});
  const formats:Record<string,ReturnType<typeof zero>>=Object.create(null);
  const total=zero(), durations:number[]=[];
  const outcomes:string[]=[];
  const issues:Record<string,number>={};
  for (let i=0;i<repeat;i++) for (const [index,{input,linked,items}] of cases.entries()) {
    let questions=0;
    // Simulate a refusal locally so the reducer, including its rejection
    // budget, decides which snatches would actually need a model request.
    const run=replay(input,undefined,spellings=>{questions+=spellings.length;return [];});
    durations.push(run.ms);
    const outcome=JSON.stringify([run.selected,run.inspections,run.listings.results.map(r=>r.prospects.map(p=>p.item)),
      [...run.files].map(([key,f])=>[key,f.bundles.map(b=>b.item)])]);
    if(i) {
      if (outcome!==outcomes[index]) throw Error("Different outcomes across repetitions");
      continue;
    }
    outcomes.push(outcome);
    const listing=run.listings.results.find(r=>r.listing===linked)!;
    const files=run.files.get(linked)!;
    const covered = (rows:readonly {item:string}[])=>items.every(id=>rows.some(r=>r.item===id));
    if(!covered(listing.prospects)) {
      const reason = listing.conflicts[0]?.reason ?? listing.unresolved[0]?.reason ?? "no-claim";
      issues[reason]=(issues[reason]??0)+1;
    }
    for (const counts of [total,formats[input.format]??=zero()]) {
      counts.cases++;
      if (covered(listing.prospects)) counts.recognized++;
      if (covered(files.bundles)) counts.filesRecognized++;
      if (input.releases.length>1) counts.contrasts++;
      if (run.listings.results.some(r=>r.listing!==linked && r.prospects.length)) counts.contrastMatches++;
      counts.inspections+=run.inspections;
      counts.snatchesWithoutDownload+=run.inspections-Number(run.selected!==undefined);
      counts.aliasCandidates+=questions;
      if (run.selected===linked) counts.choseLinked++;
      else if (run.selected!==undefined) counts.choseContrast++;
      else counts.withheld++;
    }
  }
  return {split,repeat,works:new Set(group.map(c=>words(c.title))).size,formats,total,issues,
    requestToFirstAddOrStopMs:latency(durations),modelCalls:0,estimatedUsd:0};
}

if (import.meta.main) {
  try {
    const [filename,split="dev",repeat="3",...extra]=process.argv.slice(2);
    if (!filename || extra.length || (split!=="dev" && split!=="holdout")) throw Error();
    const file=realpathSync(filename);
    const rel=relative(resolve(import.meta.dir,"../.."),file);
    const st=lstatSync(file);
    if (!st.isFile() || st.uid!==process.getuid?.() || (st.mode & 0o077) || (!rel.startsWith("../") && !isAbsolute(rel))) throw Error();
    const bytes=readFileSync(file,"utf8");
    const dataset=JSON.parse(bytes);
    if (dataset.version!==1 || !Array.isArray(dataset.cases) ||
        dataset.cases.some((row:HistoricalCase)=>!["audiobook","ebook","movie","tv"].includes(row.format))) throw Error();
    console.log(JSON.stringify({snapshot:hash(bytes).slice(0,16),...benchmark(dataset.cases,split,Number(repeat))},null,2));
  } catch {
    console.error("Cannot replay. Supply an owner-only v1 snapshot outside the checkout, dev or holdout, and 1–20 repeats.");
    process.exitCode=1;
  }
}
