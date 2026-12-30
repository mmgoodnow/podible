import type { Database } from "bun:sqlite";
import { lstatSync } from "node:fs";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Registration } from "@podible/engine/values/family";
import type { File, Inspection, Notice, Publication, Transfer, Version } from "@podible/engine/values/engine";
import type { Listing } from "@podible/engine/values/evidence";
import { fingerprint } from "@podible/lifecycle/rankings";
import { attemptScope, LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { adoptBookContent, assertBookObjects } from "../../library/book-storage";
import { getDurationSeconds } from "../../media/probe-cache";
import { sealTransfers } from "./engine-sources";
import { lostSources, queueNotice, registerTransfer, resolveMembers, type LibraryTarget } from "./engine-library";
import { fileIdentity, previousExtents, reservationAudience, reservations, restoredSelections, retainedMedia } from "./engine-request";
import type { InstalledCatalog } from "../lifecycle-catalog";
import { sql, typedGet } from "@podible/database";
import { TorrentRecordsRepo } from "../../db/torrent-records";
import { playbackRecord } from "../../db/lifecycle/playback-record";

function outputIdentity(path:string, file:File) {
  const stat = lstatSync(path, { bigint: true });
  if (!stat.isFile() || stat.size !== BigInt(file.bytes)) throw Error("Missing ordered content");
  return fingerprint([path, String(stat.dev), String(stat.ino), String(stat.mtimeNs), file.id, file.revision]);
}

// Selection, pressure and retirement all require the same inspected objects.
// A seed path may now be independent, so verify the managed object directly.
export function orderedDestination(root:string, items:readonly {files:readonly File[]; output:unknown}[]) {
  const paths=items.map(({files,output})=>{
    if (!Array.isArray(output) || !files.length || output.length!==files.length) throw Error("Missing ordered output");
    return files.map((file,index)=>{
      const {path,identity}=output[index];
      if (identity!==outputIdentity(path,file)) throw Error("Changed ordered object");
      return path as string;
    });
  });
  return { paths,digest:fingerprint([root,paths]),
    storage:()=>assertBookObjects(root,paths.flat()),
    validate() {
      for (const [i,{files,output}] of items.entries()) for (const [j,file] of files.entries())
        if (!Array.isArray(output) || outputIdentity(paths[i]![j]!,file)!==output[j].identity)
          throw Error("Changed ordered object");
    },
  };
}

export function assertOrderedSelection(db:Database,item:string,version:string,publisher:string,files:readonly File[],output:unknown) {
  if (!typedGet(db,sql`SELECT 1 FROM lifecycle_publications WHERE item_id=${item}
      AND publisher_id=${publisher} AND status='active' AND version_id=${version}`))
    throw Error("Changed ordered selection");
  const selected=new LifecycleStore(db).reuseFiles([item]).get(item)!;
  if (!Array.isArray(output) || selected.length!==files.length || selected.some((entry,i)=>
      entry.id!=="managed:"+output[i].identity || entry.path!==output[i].path || entry.sizeBytes!==files[i]!.bytes))
    throw Error("Changed ordered membership");
}

// Read-only scopes from the actual installed catalogs. A missing declaration,
// changed work or foreign custody never becomes a maintenance capability.
export function orderedStorage(db:Database, catalogs:readonly InstalledCatalog[]) {
  const entries=new Map(catalogs.flatMap(c=>c.entries.map(e=>[e.work.workId,{family:c.identity.family,items:e.work.items}] as const)));
  const records=new TorrentRecordsRepo(db);
  function lookup(clientId:string,nativeId:string) {
    if (!entries.size) return;
    const row=records.get(clientId,nativeId);
    if (!row || row.backend!==null) return;
    const owner=typedGet(db,sql<{work:string;family:string}>`
      SELECT c.work_id work,w.family FROM lifecycle_transfer_custody c JOIN lifecycle_works w ON w.id=c.work_id
      WHERE c.transfer_id=${row.transfer_id}`);
    const entry=owner && entries.get(owner.work);
    if (!owner || !entry || entry.family!==owner.family || entry.items.length!==1) return;
    const {id,format}=entry.items[0]!;
    if (!typedGet(db,sql`SELECT 1 FROM lifecycle_items WHERE id=${id} AND format=${format} AND work_id=${owner.work}`)) return;
    return {...row,registeredWork:owner.work,registeredItem:id};
  }
  return {
    lookup,
    async verify(root:string, version:string, item:string, publisher:string,
      rows:readonly {id:string;path:string;nativeId:string;clientId:string}[]) {
      const {publication,inspections,proof}=playbackRecord(db,{active:version,item,publisher});
      if (!rows.length || rows.length!==publication.bindings.length) throw Error("Missing ordered membership");
      const files=publication.bindings.map((binding,i)=>{
        const row=rows[i]!;
        if (lookup(row.clientId,row.nativeId)?.registeredItem!==item) throw Error("Changed ordered custody");
        const file=inspections.find(c=>c.files[binding.index]?.id===binding.file)?.files[binding.index];
        if (!file || file.revision!==binding.revision || row.path!==proof.outputs[i].path ||
            row.id!=="managed:"+proof.outputs[i].identity) throw Error("Changed ordered output");
        return file;
      });
      const destination=orderedDestination(root,[{files,output:proof.outputs}]);
      await destination.storage();
      const identities=files.map((file,i)=>fileIdentity(file,rows[i]!.path));
      if (fingerprint([version,item,publication.bindings,identities])!==proof.evidence) throw Error("Changed ordered evidence");
      destination.validate();
      assertOrderedSelection(db,item,version,publisher,files,proof.outputs);
    },
  };
}

// The existing items transport grants a catalog work, never a destination
// filename or a release. Supply the same data and effects as the native views.
export function orderedLibrary(db: Database, acquisitionId: string, settings: AppSettings, family: string,
  readers: readonly Registration[], check: () => void) {
  function verifiedOutput(target:LibraryTarget, version:Version, files:readonly File[], publication:Publication) {
    const { selected,origins,bindings,evidence } = resolveMembers(db,target,version,files);
    if (publication.result.kind !== "ready" || publication.version !== version.id ||
        publication.id !== fingerprint([publication.destination,version.id,bindings]) ||
        fingerprint(publication.bindings) !== fingerprint(bindings)) throw Error("Stale ordered publication");
    const proof = JSON.parse(publication.result.proof);
    if (proof.evidence !== evidence || proof.id !== publication.id || proof.outputs.length !== selected.length)
      throw Error("Stale ordered destination");
    const sources = new Map<string,{transferId:string;releaseId:string;fileIds:string[]}>();
    const objects = selected.map((file,i) => {
      const { path,identity } = proof.outputs[i];
      if (identity !== outputIdentity(path,file)) throw Error("Changed ordered object");
      const { transfer,release } = origins[i]!;
      const part = sources.get(transfer) ?? {transferId:transfer,releaseId:release,fileIds:[]};
      if (part.releaseId !== release) throw Error("Changed ordered transfer");
      const id = "managed:" + identity;
      part.fileIds.push(id);
      sources.set(transfer,part);
      return {id,path,sizeBytes:file.bytes};
    });
    return { selected,origins,objects,parts:[...sources.values()] };
  }

  function current() {
    check();
    const rows = reservations(db, acquisitionId);
    const first = rows[0];
    if (!first || rows.some(r => r.work !== first.work || r.format !== first.format ||
        r.active !== first.active || r.publisher !== first.publisher)) throw Error("Unverified ordered reservation");
    const declarations = readers.filter(r => r.format === first.format && r.catalog?.family === family);
    const entries = declarations.flatMap(r => r.catalog!.entries).filter(e => e.catalog.work === first.work);
    if (declarations.length !== 1 || entries.length !== 1)
      throw Error("Unsupported ordered destination");
    const catalog = entries[0]!.catalog;
    if (catalog.items.length !== 1 || rows.some(r => r.item !== catalog.items[0]!.id ||
        r.format !== catalog.items[0]!.format)) throw Error("Unreserved catalog item");
    const { demands, withdrawn } = reservationAudience(db, rows, { recovery: true, requireUser: true });
    const media = {files:[] as File[],inspections:[] as Inspection[]};
    const active: Version[] = [];
    const restored = first.active ? restoredSelections(db,acquisitionId,[first.item]) : undefined;
    if (!restored && first.active && first.publisher !== acquisitionId) {
      if (!first.publisher) throw Error("Missing ordered publisher");
      const { version,publication,inspections } = playbackRecord(db,{active:first.active,publisher:first.publisher,item:first.item});
      if (version.id !== first.active) throw Error("Changed ordered version");
      const original = inspections.flatMap(record => record.files);
      const previous:LibraryTarget = {acquisition:first.publisher,catalog,title:catalog.groups[0].names[0],rootId:"books"};
      const {selected,origins,objects,parts} = verifiedOutput(previous,version,original,publication);
      const store = new LifecycleStore(db);
      const files = store.reuseFiles([first.item]).get(first.item)!;
      const sources = store.versionSources(first.active,first.publisher);
      if (fingerprint(files)!==fingerprint(objects) || sources.length!==parts.length ||
          sources.some(({source,fileIds},i) => source.transferId!==parts[i]!.transferId ||
            source.key!==parts[i]!.releaseId || fingerprint([...parts[i]!.fileIds].sort())!==fingerprint(fileIds)))
        throw Error("Changed ordered sources");
      retainedMedia(version,inspections,selected.map((file,i) => ({
        file,offer:origins[i]!.offer,path:objects[i]!.path,origin:origins[i]!,
      })),media);
      active.push({...version,status:"active"});
    }
    return { catalog, demands, withdrawn, active, restored, ...media, format: first.format, acquisition: first.acquisition,
      extents: previousExtents(db, acquisitionId, [first.item]) };
  }
  const initial = current();
  const target: LibraryTarget = { acquisition: initial.acquisition, catalog: initial.catalog,
    title: initial.catalog.groups[0].names[0], rootId: "books" };
  const guard = () => {
    check();
    if (!db.inTransaction) throw Error("Unfenced ordered publication");
  };
  const media = {
    ...initial,
    lostSources:(transfer:Transfer)=>lostSources(db,acquisitionId,transfer),
    register(transfer: Transfer, listing: Listing, nativeId: string) {
      registerTransfer(db,target,transfer,listing,nativeId,guard);
    },
    async publish(version: Version, files: readonly File[], destination: string): Promise<Publication> {
      const { selected, bindings, evidence } = resolveMembers(db,target,version,files);
      const outputs = [];
      for (const file of selected) {
        check();
        const path = await adoptBookContent(settings.libraryRoot,file.pathRef,fingerprint([file.id,file.revision]),
          () => { check(); fileIdentity(file); });
        const duration = getDurationSeconds(path,lstatSync(path).mtimeMs);
        if (!duration || duration <= 0) throw Error("Unreadable ordered audio");
        outputs.push({ path, identity: outputIdentity(path,file) });
      }
      const id = fingerprint([destination,version.id,bindings]);
      const proof = JSON.stringify({ id,evidence,outputs });
      return { id,destination,version:version.id,bindings,result:{kind:"ready",proof,at:new Date().toISOString()} };
    },
    activate(batch: { version: Version; publication: Publication; previous: string | null }[], files: readonly File[]) {
      guard();
      if (batch.length !== 1 || batch[0]!.previous !== (current().active[0]?.id ?? null))
        throw Error("Invalid ordered activation");
      const { version,publication,previous } = batch[0]!;
      const store = new LifecycleStore(db,undefined,guard);
      const { objects,parts } = verifiedOutput(target,version,files,publication);
      store.stage({ acquisitionId, versionId:version.id, transferId:parts[0]!.transferId,
        releaseId:parts[0]!.releaseId, sources:parts, items:[{itemId:version.item,files:objects}] });
      sealTransfers(db,acquisitionId,version.id,parts,guard);
      const versions = new VersionStore(db);
      const scope = attemptScope(acquisitionId);
      const {wanted} = store.assertStaged(acquisitionId,version.id);
      if (!versions.promote({version:version.id,wanted,verified:[version.item],quality:previous ? "replacement" : "initial",
        expected:[{id:version.item,active:previous}],fence:{scope,revision:0}}))
        throw Error("Changed ordered publication");
      versions.close(scope,version.id);
    },
    notify(notice: Notice) { queueNotice(db,target,notice,guard,"Podible"); },
  };
  return { current,media };
}
