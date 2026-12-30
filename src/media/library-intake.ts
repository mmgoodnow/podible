import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { lstat,readlink,realpath,opendir } from "node:fs/promises";
import path from "node:path";
import { z } from "zod";
import { recordImports,confirmImport,importEvidence,type Incoming } from "@podible/lifecycle/store";
import type { AppSettings } from "@podible/application/settings-schema";
import type { StewardshipConnection } from "./torrent-stewardship";

const number=z.number().int().nonnegative().safe();
const hash=z.string().regex(/^[a-f0-9]{40}$/i);
const token=z.string().regex(/^[a-f0-9]{64}$/);
export const scanInput=z.strictObject({directory:z.string().max(4096).optional(),transmission:z.boolean()})
  .refine(v=>v.directory || v.transmission);
export const confirmInput=z.strictObject({id:token,evidence:token,item:z.string().min(1).max(512)});
export const reviewInput=z.strictObject({query:z.string().max(200).default(""),offset:number.default(0)});
export const reviewOutput=z.object({
  transfers:number, files:number, unresolved:number,
  review:z.array(z.object({id:token,evidence:token,label:z.string(),size:number.nullable(),torrent:z.boolean()})),
  items:z.array(z.object({id:z.string(),title:z.string()})),
});

const maxFiles=100_000;
async function identity(file:string,size:number,alias?:(target:string)=>void) {
  try {
    if (size<=0 || path.resolve(file)!==file || await realpath(path.dirname(file))!==path.dirname(file)) return null;
    const st=await lstat(file,{bigint:true});
    // Transmission views can pin an active object through a direct link. Never
    // follow a client-provided path. Match it to verified library paths below.
    if (alias && st.isSymbolicLink()) alias(path.resolve(path.dirname(file),await readlink(file)));
    return st.isFile() && st.size===BigInt(size) ? [st.dev,st.ino,st.size,st.mtimeNs].join(":") : null;
  } catch { return null; }
}

const torrent=z.object({hashString:hash,downloadDir:z.string().min(1),name:z.string(),
  files:z.array(z.object({name:z.string().min(1),length:number,bytesCompleted:number})).max(maxFiles)});

async function collect(connection:StewardshipConnection|null, directory?:string) {
  const rows:Incoming[]=[], aliases=new Map<Incoming,string>();
  function add(row:Incoming) {
    if (rows.length>=maxFiles) throw new Error("Import a smaller library directory.");
    rows.push(row);
  }
  async function walk(parent:string) {
    if (await realpath(parent)!==parent) throw new Error("Use a directory without symbolic links.");
    for await(const entry of await opendir(parent)) {
      const file=path.join(parent,entry.name);
      if (entry.isDirectory()) await walk(file);
      if (!entry.isFile()) continue;
      const size=(await lstat(file)).size;
      add({path:file,size,label:entry.name,identity:await identity(file,size)});
    }
  }
  if (directory) {
    if (directory===path.sep || path.resolve(directory)!==directory) throw new Error("Use an absolute library directory.");
    await walk(directory);
  }
  if (connection) {
    if(!connection.listHashes) throw new Error("Cannot list torrents.");
    const hashes=z.array(z.object({hashString:hash})).max(25000).parse((await connection.listHashes()).torrents)
      .map(row=>row.hashString.toLowerCase());
    for (let i=0;i<hashes.length;i+=25) {
      const batch=hashes.slice(i,i+25);
      const result=await connection.get(batch,["hashString","name","downloadDir","files"]);
      const pending=new Set(batch);
      for(const t of z.array(torrent).parse(result.torrents)) {
        const infoHash=t.hashString.toLowerCase();
        if(!pending.delete(infoHash)) throw new Error("Unexpected torrent identity.");
        const client={clientId:connection.clientId,infoHash};
        if(!t.files.length) add({client,label:t.name,path:"",size:0,identity:null});
        for (const f of t.files) {
          if(!path.isAbsolute(t.downloadDir) || f.name.split("/").some(s=>!s || s===".." || s==="."))
            throw new Error("Unexpected torrent file path.");
          const file=path.join(t.downloadDir,f.name);
          const row:Incoming={client,path:file,size:f.length,label:t.name+" / "+path.basename(file),identity:null};
          if (f.bytesCompleted===f.length)
            row.identity=await identity(file,f.length,target=>aliases.set(row,target));
          add(row);
        }
      }
      if (pending.size) throw new Error("A torrent changed during the scan. Try again.");
    }
  }
  return {rows,aliases};
}

const catalog=`SELECT i.id,coalesce(m.metadata_json->>'$.title',e.metadata_json->>'$.title',b.title,i.id)
  || ' · ' || i.format || coalesce(' S'||n.season||' E'||n.episode,'') AS title
  FROM lifecycle_items i
  LEFT JOIN movie_target_keys k ON k.scope=i.id LEFT JOIN movies m ON m.id=k.movie_id
  LEFT JOIN lifecycle_tv_items t ON t.item_id=i.id LEFT JOIN tv_entries e ON e.id=t.entry_id
  LEFT JOIN tv_episode_numbering n ON n.entry_id=e.id AND n.episode_id=t.episode_id AND n.scheme='tvdb:aired'
  LEFT JOIN books b ON i.work_id='book:'||b.id`;

export class LibraryIntake {
  constructor(private db:Database,private beforeWrite:()=>void) {}
  async scan(settings:AppSettings,input:z.infer<typeof scanInput>,connection:StewardshipConnection|null) {
    if(input.transmission && !connection) throw new Error("Transmission is unavailable.");
    const {rows,aliases}=await collect(input.transmission ? connection : null,input.directory);
    const current=()=>typedAll(this.db, dbSql.selectFrom("lifecycle_publications as p")
      .innerJoin("lifecycle_version_files as v", j => j.onRef("v.item_id", "=", "p.item_id").onRef("v.version_id", "=", "p.version_id"))
      .innerJoin("lifecycle_files as f", "f.id", "v.file_id").innerJoin("lifecycle_items as i", "i.id", "p.item_id")
      .select(["f.id", "f.path", "f.size_bytes as size", "i.format"]).distinct()
      .where("p.status", "=", "active").orderBy("f.id").orderBy("i.format"));
    const files=current(), matches=new Map<string,Set<string>>();
    const active=new Map<string,string>();
    const sizes=new Set(rows.map(row=>row.size));
    for (const f of files) {
      if(!sizes.has(f.size)) continue;
      const root=f.format==="movie"?settings.movies.managedRoot:f.format==="tv"?settings.tv.managedRoot:null;
      const object=root?path.join(root,"objects",f.path):f.path;
      const key=await identity(object,f.size);
      if (!key) continue;
      active.set(JSON.stringify([object,f.size]),key);
      const ids=matches.get(key) ?? new Set<string>();
      matches.set(key,ids.add(f.id));
    }
    for (const [row,target] of aliases)
      row.identity=active.get(JSON.stringify([target,row.size])) ?? null;
    immediateTransaction(this.db, this.beforeWrite, () => {
      if(JSON.stringify(files)!==JSON.stringify(current())) throw new Error("The library changed during import.");
      recordImports(this.db,rows,matches);
    });
  }
  async confirm(input:z.infer<typeof confirmInput>) {
    const file=typedGet(this.db, dbSql.selectFrom("lifecycle_imports as a").innerJoin("lifecycle_files as f", "f.id", "a.file_id")
      .select(["f.path", "f.size_bytes as size"]).where("a.id", "=", input.id));
    const key=file && await identity(file.path,file.size);
    if (!file || !key || importEvidence(key,file.size)!==input.evidence)
      throw new Error("File missing, incomplete or changed. Rescan before confirming.");
    immediateTransaction(this.db, this.beforeWrite, () => confirmImport(this.db,input.id,input.evidence,input.item));
  }
  review(input:z.infer<typeof reviewInput>, label:(s:string)=>string) {
    const missing="matched_file IS NULL AND confirmed_item IS NULL";
    const counts=typedGet(this.db, sql<{transfers:number;files:number;unresolved:number}>`SELECT count(DISTINCT transfer_id) transfers,count(DISTINCT file_id) files,
      count(*) FILTER(WHERE ${sql.raw(missing)}) unresolved FROM lifecycle_imports`)!;
    const rows=typedAll(this.db, sql<{id:string;evidence:string;label:string;size:number|null;torrent:number}>`
      SELECT a.id,a.evidence,a.label,f.size_bytes size,a.transfer_id IS NOT NULL torrent
      FROM lifecycle_imports a LEFT JOIN lifecycle_files f ON f.id=a.file_id
      WHERE ${sql.raw(missing)} ORDER BY a.label,a.id LIMIT 25 OFFSET ${input.offset}`);
    const items=input.query ? typedAll(this.db, sql<{id:string;title:string}>`SELECT * FROM (${sql.raw(catalog)}) WHERE instr(lower(title),lower(${input.query})) ORDER BY title,id LIMIT 50`) : [];
    return {...counts,review:rows.map(row=>({...row,label:label(row.label),torrent:!!row.torrent})),
      items:items.map(item=>({...item,title:label(item.title)}))};
  }
}
