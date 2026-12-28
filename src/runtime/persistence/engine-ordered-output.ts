import type { Database } from "bun:sqlite";
import { lstatSync } from "node:fs";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Registration } from "@podible/engine/values/family";
import type { Demand, File, Inspection, Notice, Publication, Transfer, Version } from "@podible/engine/values/engine";
import type { Listing } from "@podible/engine/values/evidence";
import { fingerprint } from "@podible/lifecycle/rankings";
import { attemptScope, LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { adoptBookContent } from "../../library/book-storage";
import { getDurationSeconds } from "../../media/probe-cache";
import { sealTransfers } from "./engine-sources";
import { queueNotice, registerTransfer, resolveMembers, type LibraryTarget } from "./engine-library";
import { previousExtents, reservations, retainedMedia } from "./engine-request";
import { playbackRecord } from "../../db/lifecycle/playback-record";

// The existing items transport grants a catalog work, never a destination
// filename or a release. Supply the same data and effects as the native views.
export function orderedLibrary(db: Database, acquisitionId: string, settings: AppSettings, family: string,
  readers: readonly Registration[], check: () => void) {
  const outputIdentity = (path: string, file: File) => {
    const stat = lstatSync(path, { bigint: true });
    if (!stat.isFile() || stat.size !== BigInt(file.bytes)) throw Error("Missing ordered content");
    return fingerprint([path, String(stat.dev), String(stat.ino), String(stat.mtimeNs), file.id, file.revision]);
  };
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
    if (declarations.length !== 1 || entries.length !== 1 || declarations[0]!.source !== "audio")
      throw Error("Unsupported ordered destination");
    const catalog = entries[0]!.catalog;
    if (catalog.items.length !== 1 || rows.some(r => r.item !== catalog.items[0]!.id ||
        r.format !== catalog.items[0]!.format)) throw Error("Unreserved catalog item");
    const demands: Demand[] = rows.map(row => {
      if (!row.request || !row.created || !row.source || row.user === null) throw Error("Missing ordered demand");
      return { id: JSON.stringify([row.request,row.item]), actor: String(row.user), source: row.source,
        generation: Date.parse(row.created), item: row.item, purpose: "library", state: "wanted" };
    });
    const media = {files:[] as File[],inspections:[] as Inspection[]};
    const active: Version[] = [];
    if (first.active && first.publisher !== acquisitionId) {
      if (!first.publisher) throw Error("Missing ordered publisher");
      const { staged,publication,changes } = playbackRecord(db,{active:first.active,publisher:first.publisher,item:first.item});
      const version = staged.version;
      if (version.id !== first.active) throw Error("Changed ordered version");
      const original = changes.flatMap(change => change.kind==="record-inspection" ? change.files : []);
      const previous:LibraryTarget = {acquisition:first.publisher,catalog,title:catalog.groups[0].names[0],rootId:"books"};
      const {selected,origins,objects,parts} = verifiedOutput(previous,version,original,publication.publication);
      const store = new LifecycleStore(db);
      const files = store.reuseFiles([first.item]).get(first.item)!;
      const sources = store.versionSources(first.active,first.publisher);
      if (fingerprint(files)!==fingerprint(objects) || sources.length!==parts.length ||
          sources.some(({source,fileIds},i) => source.transferId!==parts[i]!.transferId ||
            source.key!==parts[i]!.releaseId || fingerprint([...parts[i]!.fileIds].sort())!==fingerprint(fileIds)))
        throw Error("Changed ordered sources");
      retainedMedia(db,version,first.publisher,changes,selected.map((file,i) => ({
        file,offer:origins[i]!.offer,path:objects[i]!.path,origin:origins[i]!,
      })),media);
      active.push({...version,status:"active"});
    }
    return { catalog, demands, active, ...media, format: first.format, acquisition: first.acquisition,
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
    register(transfer: Transfer, listing: Listing, nativeId: string) {
      registerTransfer(db,target,transfer,listing,nativeId,guard);
    },
    async publish(version: Version, files: readonly File[], destination: string): Promise<Publication> {
      const { selected, bindings, evidence } = resolveMembers(db,target,version,files);
      const outputs = [];
      for (const file of selected) {
        check();
        const path = await adoptBookContent(settings.libraryRoot,file.pathRef,fingerprint([file.id,file.revision]));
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
