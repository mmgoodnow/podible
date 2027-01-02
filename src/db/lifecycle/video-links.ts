import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet, typedRun } from "@podible/database";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { playbackEvidence } from "@podible/lifecycle/publication-facts";
import { checkSharedLinks } from "./publication-reads";

type Binding = {version:string; item:string; file:string; relativePath:string};
type Evidence=ReturnType<typeof playbackEvidence>;
type Assigned = Binding & {seal:string; sourceSeal:string|null; content:string; sizeBytes:number} & Evidence;
const evidence=sql`l.source_seal AS sourceSeal,r.publisher_id AS writer,r.version AS recording,r.publication AS receipt,r.seal AS receiptSeal`;

function signature(row:Binding,proof?:Evidence,sourceSeal?:string|null) {
  const {version,item,file,relativePath}=row;
  if (!relativePath || relativePath.includes("\\") || relativePath.includes("\0") ||
      relativePath.split("/").some(p=>!p || p==="." || p===".." || p.startsWith(".podible")))
    throw Error("Invalid playback link assignment");
  // An observed source can authorize restoring this exact link. It never
  // supplies a reading or grants permission to replace a version.
  if (sourceSeal!=null) {
    if (!sourceSeal || proof?.receipt) throw Error("Conflicting playback evidence");
    return fingerprint([version,item,file,relativePath,"observed",sourceSeal]);
  }
  return fingerprint([version,item,file,relativePath,proof?.writer,proof?.recording,proof?.receipt,proof?.receiptSeal]);
}

function checked<T extends Assigned>(row:T) {
  if (!row.content || row.seal!==signature(row,row,row.sourceSeal)) throw Error("Incomplete playback link assignment");
  return row;
}

export function videoLink(db:Database,version:string,item:string,file?:string) {
  const [row,extra]=typedAll(db,sql<Assigned>`
    SELECT l.version_id AS version,l.item_id AS item,l.file_id AS file,l.relative_path AS relativePath,l.seal,${evidence},
      c.path AS content,c.size_bytes AS sizeBytes
    FROM video_playback_links l JOIN lifecycle_files c ON c.id=l.file_id
    LEFT JOIN lifecycle_playback_records r USING(version_id,item_id)
    WHERE l.version_id=${version} AND l.item_id=${item} ${file ? sql`AND l.file_id=${file}` : sql``} LIMIT 2`);
  if (extra) throw Error("Ambiguous playback link assignment");
  return row && checked(row);
}

// Retries can observe the original assignment, never rename it. Only
// siblings in the same target using the same version and file may share it.
export function assignVideoLink(db:Database,binding:Binding,sourceSeal?:string) {
  if (!db.inTransaction) throw Error("Unfenced playback link assignment");
  const {version,item,file,relativePath}=binding;
  const seal=signature(binding,undefined,sourceSeal);
  const scope=item.split(":").slice(0,2).join(":");
  if (typedGet(db,sql`SELECT 1 FROM video_playback_links
      WHERE relative_path=${relativePath} AND (version_id<>${version} OR file_id<>${file}
        OR (item_id<>${scope} AND item_id NOT GLOB ${scope+":*"})) LIMIT 1`))
    throw Error("Conflicting playback link assignment");
  typedRun(db,sql`INSERT INTO video_playback_links(version_id,item_id,file_id,relative_path,seal,source_seal)
    VALUES (${version},${item},${file},${relativePath},${seal},${sourceSeal ?? null}) ON CONFLICT DO NOTHING`);
  const assigned=videoLink(db,version,item,file);
  if (!assigned || assigned.seal!==seal) throw Error("Changed playback link assignment");
  return assigned;
}

// The activation and its receipt commit in one transaction. Subsequent
// lookups can validate the exact receipt in the same query as the link.
export function bindPlayback(db:Database,binding:Binding,proof:Evidence) {
  if (!db.inTransaction || !typedRun(db,sql`UPDATE video_playback_links SET source_seal=NULL,seal=${signature(binding,proof)}
    WHERE version_id=${binding.version} AND item_id=${binding.item} AND file_id=${binding.file}
      AND relative_path=${binding.relativePath}`).changes) throw Error("Lost video link assignment");
}

type Row = Assigned & {publisher:string; selected:number; incomplete:number};
type View = { versionId:number; itemIds:string[]; content:string; sizeBytes:number; relativePath:string;
  output?:{link:string;object:string;serverPath:string} };

// Enumerate logical selections against their exact physical destinations.
// Neither catalog edits nor the replacement of a sibling can rename a link.
export function publicationViewRows(db:Database,kind:"tv"|"movie",target?:number,includeStaged=true) {
  checkSharedLinks(db,kind,target,includeStaged);
  const scope=kind+":"+(target ?? "*")+(kind==="tv" ? ":*" : "");
  const rows=typedAll(db,sql<Row>`
    SELECT p.version_id AS version,p.item_id AS item,p.publisher_id AS publisher,f.file_id AS file,
      l.relative_path AS relativePath,l.seal,${evidence},c.path AS content,c.size_bytes AS sizeBytes,
      p.status='active' AS selected,
      EXISTS(SELECT 1 FROM video_playback_links s WHERE s.relative_path=l.relative_path
        AND NOT EXISTS(SELECT 1 FROM lifecycle_publications sibling
          WHERE sibling.item_id=s.item_id AND sibling.status=p.status)) AS incomplete
    FROM lifecycle_publications p
    LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
    LEFT JOIN video_playback_links l USING(version_id,item_id,file_id)
    LEFT JOIN lifecycle_files c ON c.id=f.file_id
    LEFT JOIN lifecycle_playback_records r USING(version_id,item_id)
    WHERE p.item_id GLOB ${scope} ${includeStaged ? sql`` : sql`AND p.status='active'`}
    ORDER BY p.item_id,p.status,f.sequence`);
  const links=new Map<string,View>();
  for (const row of rows) {
    const {version,item,relativePath,content,sizeBytes}=checked(row);
    if (row.incomplete) throw Error("Cannot partially replace a combined episode file");
    const versionId=Number(version.split(":")[1]);
    const link:View=links.get(relativePath) ?? {relativePath,content,sizeBytes,versionId,itemIds:[]};
    if (link.versionId!==versionId || link.content!==content) throw Error("Conflicting playback link assignment");
    if (row.selected && row.receipt) {
      const {output}=JSON.parse(JSON.parse(row.receipt).result.proof);
      if (row.writer!==row.publisher || output.id!==versionId || !output.link || !output.object ||
          link.output && (link.output.link!==output.link || link.output.object!==output.object))
        throw Error("Changed playback link receipt");
      link.output=output;
    }
    if (!link.itemIds.includes(item)) link.itemIds.push(item);
    links.set(relativePath,link);
  }
  return [...links.values()];
}
