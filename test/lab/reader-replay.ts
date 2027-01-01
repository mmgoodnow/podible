import type { HistoricalCase } from "./capture-reader-cases";
import { emptySlice, step, apply } from "@podible/engine/step";
import type { Event, Receipt, Slice } from "@podible/engine/values/engine";
import type { Alias, Catalog, Term, FileEntry, FileKey, Hints, FileReading, Listing, ListingReading, Some } from "@podible/engine/values/evidence";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { defaultPolicy } from "../../src/media/lifecycle-policy";

export type Input = { format: string; catalog: Catalog; releases: { title: string; files: string[] }[] };
export type Replay = {
  listings: ListingReading;
  files: Map<string, FileReading>;
  selected?: string;
  inspections: number;
  modelCalls: number;
  ms: number;
};

function some<T>(rows: T[]): Some<T> {
  if (!rows.length) throw Error("Empty benchmark evidence");
  return [rows[0], ...rows.slice(1)];
}

// Only the inputs cross this boundary. The answer key, provenance, and split
// are deliberately absent. Use the production reducer up to its first add.
// Every external action is answered from local evidence or stops the replay.
export function replay({format,catalog,releases}: Input,
  fileHint?: (raw:FileEntry) => { alias:string; path:string } | undefined,
  confirm?: (spellings:readonly string[], aliases:readonly Alias[])=>readonly number[]): Replay {
  const {work,revision,items} = catalog;
  const registration = registrationFor(format);
  const {reader,readerVersion,schema,fields} = registration;
  const policy = defaultPolicy(catalog,registration,undefined,confirm?{model:"offline",prompt:"1",schema:"1"}:undefined);
  const at = "2026-01-01T00:00:00Z";
  const source = "fixture";
  const basis = {work, catalog:revision, format, reader:readerVersion, schema, revision:"1"};
  const listings = some<Listing>(releases.map(({title},i)=>({
    id:String(i),title,revision:"1",labels:[],foundBy:[{via:"manual",source}],
  })));
  const index = some(listings.map(({id})=>({
    id, source:{source,externalId:id,revision:"1"}, bytes:releases[Number(id)].files.length * 1024,
  })));
  const ids = some(items.map(i=>i.id));
  const search = {endpoint:source,query:"query",items:ids,status:"due" as const};
  let state:Slice = {
    ...emptySlice([{scope:"catalog",id:work,revision}]),
    catalog:{work,revision,items,fields,itemSets:catalog.itemSets,queries:[{id:search.query,items:ids}]},
    policy, searches:[search],
    demands:ids.map(item=>({id:"d"+item,item,actor:"actor",state:"wanted",purpose:"library",source:"direct",generation:1})),
    devices:[{device:"disk",online:true,availableBytes:1e12,reservedBytes:0}],
    admissions:listings.map(({id})=>({release:id,revision:"1",approval:"granted",
      placement:{client:"local",device:"disk",root:"root",target:"release"+id}})),
  };
  const files = new Map<string,FileReading>();
  let readings:ListingReading|undefined, inspections=0, modelCalls=0;
  const members = (release:string) => some<FileEntry>(releases[Number(release)].files.map((path,index)=>({
    index, path, bytes:1024, properties:[], tracks:[],
  })));
  const readFiles = (release:string, hints?:Hints<FileKey>) => {
    const listing = listings[Number(release)];
    // File-stage hints are evaluated after listing selection. Only an
    // observed spelling may be attached to the requested catalog work.
    const spellings = new Set<string>();
    const paths = members(release).map(file=>{
      const hint = fileHint?.(file);
      if (!hint) return file;
      spellings.add(hint.alias);
      return {...file,path:hint.path};
    });
    const [first,...rest] = catalog.groups;
    const scope:Catalog = spellings.size ? {...catalog,groups:[
      {...first,names:[...first.names,...spellings]}, ...rest]} : catalog;
    const result = reader.readFiles({catalog:scope,listing,title:listing.title,files:some(paths),
      neighbors:listings.filter(l=>l!==listing),key:{...basis,kind:"files",stage:"declared",release}},hints);
    files.set(release,result);
    return result;
  };
  function finish(selected?:string):Replay {
    const ms = performance.now() - start;
    if (!readings) throw Error("Replay never reached listing interpretation");
    // Separately measure file recognition even on candidates skipped during
    // acquisition. Exclude diagnostic work from elapsed acquisition time.
    for (const {id} of listings) if (!files.has(id)) readFiles(id);
    return { listings:readings, files, selected, inspections, modelCalls, ms };
  }
  let event:Event = {kind:"requested", demand:state.demands[0]};
  const start = performance.now();
  for (let turn=0;turn<64;turn++) {
    const decision = step(state,{id:"event"+turn,at,event});
    state = apply(state,decision);
    if (!decision.effects.length) return finish();
    if (decision.effects.length!==1) throw Error("Unmodelled concurrent action");
    const intent = decision.effects[0];
    const a = intent.action;
    let result:Receipt["result"];
    switch (a.kind) {
      case "search":
        result={kind:"discovery",search:{...search,status:"answered"},
          batches:[{key:{...basis,kind:"listings",batch:"batch"},listings:index}]};
        break;
      case "read-listings":
        readings=reader.readListings({catalog,listings,key:a.key},a.hints);
        result={kind:"listings-read",value:readings};
        break;
      case "get-file-list":
        inspections++;
        result={kind:"file-list",input:{key:{...basis,kind:"files",stage:"declared",release:a.release},
          members:some(members(a.release).map(({index,bytes})=>({index,bytes})))}};
        break;
      case "read-files":
        result={kind:"files-read",value:readFiles(a.key.release,a.hints)};
        break;
      case "assist": {
        if (!confirm || !a.request) throw Error("Unexpected assistance");
        const spellings=a.request.entries.map(({key,alias})=>{
          const {text,start,end}=alias.words[0];
          if (key.kind==="listings" && text.in==="listing") return listings[Number(text.id)].title.slice(start,end);
          if (key.kind!=="files" || text.in!=="path") throw Error("Unbound question");
          return members(key.release)[text.index].path.slice(start,end);
        });
        result={kind:"hints",input:a.key,model:a.model,reply:"offline"+(++modelCalls),accepted:confirm(spellings,a.request.entries.map(e=>e.alias))};
        break;
      }
      case "add": return finish(a.release);
      default: throw Error("Unsupported replay action "+a.kind);
    }
    event={kind:"receipt",receipt:{intent:intent.id,at,result}};
  }
  throw Error("Replay did not settle");
}

export function context(c: Pick<HistoricalCase,"title"|"author"|"year"|"aliases"|"format"|"episodes"|"items">): Catalog {
  const properties:Term[] = [];
  if (c.author) properties.push(["author",c.author]);
  if (c.year) properties.push(["year",String(c.year)]);
  const source = {provider:"catalog",revision:"1"};
  const roster = c.episodes ?? [{id:"work",absolute:[]}];
  const subjects = roster.map(({id})=>({id,properties:c.episodes?[]:properties,titles:[]}));
  const ids = subjects.map(s=>s.id);
  if (!c.items.length || !ids.length || c.items.some(i=>!ids.includes(i))) throw Error("Incomplete catalog");
  return {
    work:"work",revision:"1",searches:[],
    groups:[{id:"work",scope:"work",source,names:[c.title,...(c.aliases??[])],properties,
      subjects:[ids[0],...ids.slice(1)]}],
    subjects:[subjects[0],...subjects.slice(1)],
    items:c.items.map(id=>({id,format:c.format,subject:id,identity:[]})),
    numbers:c.episodes ? [
      {id:"aired",group:"work",source,scheme:"aired",rows:ids.map(id=>({label:id,subject:id}))},
      {id:"absolute",group:"work",source,scheme:"series",rows:c.episodes.flatMap(e=>
        e.absolute.map(label=>({label:String(label),subject:e.id})))},
    ] : [],
  };
}


export function latency(samples:number[]) {
  const ms = [...samples].sort((a,b)=>a-b);
  const p = (f:number) => Number(ms[Math.ceil(ms.length*f)-1].toFixed(3));
  return {p50:p(.5),p95:p(.95),total:Number(ms.reduce((a,b)=>a+b,0).toFixed(3))};
}
