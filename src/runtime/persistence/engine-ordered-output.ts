import type { Database } from "bun:sqlite";
import { lstatSync } from "node:fs";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Registration } from "@podible/engine/values/family";
import type { Demand, File, Notice, Publication, Transfer, Version } from "@podible/engine/values/engine";
import type { Listing } from "@podible/engine/values/evidence";
import { fingerprint } from "@podible/lifecycle/rankings";
import { attemptScope, LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { adoptBookContent } from "../../library/book-storage";
import { getDurationSeconds } from "../../media/probe-cache";
import { sealTransfers } from "./engine-sources";
import { queueNotice, registerTransfer, resolveMembers, type LibraryTarget } from "./engine-library";
import { reservations } from "./engine-request";

// The existing items transport grants a catalog work, never a destination
// filename or a release. Supply the same data and effects as the native views.
export function orderedLibrary(db: Database, jobId: number, settings: AppSettings, family: string,
  readers: readonly Registration[], check: () => void) {
  function current() {
    check();
    const rows = reservations(db, jobId);
    const first = rows[0];
    if (!first || rows.some(r => r.work !== first.work || r.format !== first.format ||
        (r.active && r.publisher !== r.acquisition))) throw Error("Unverified ordered reservation");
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
    return { catalog, demands, active: [] as Version[], format: first.format, acquisition: first.acquisition };
  }
  const initial = current();
  const target: LibraryTarget = { acquisition: initial.acquisition, catalog: initial.catalog,
    title: initial.catalog.groups[0].names[0], rootId: "books" };
  const guard = () => {
    check();
    if (!db.inTransaction) throw Error("Unfenced ordered publication");
  };
  const outputIdentity = (path: string, file: File) => {
    const stat = lstatSync(path, { bigint: true });
    if (!stat.isFile() || stat.size !== BigInt(file.bytes)) throw Error("Missing ordered content");
    return fingerprint([path, String(stat.dev), String(stat.ino), String(stat.mtimeNs), file.id, file.revision]);
  };
  const media = {
    ...initial,
    register(transfer: Transfer, listing: Listing, nativeId: string) {
      registerTransfer(db,jobId,target,transfer,listing,nativeId,guard);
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
      if (batch.length !== 1 || batch[0]!.previous !== null) throw Error("Invalid ordered activation");
      const { version,publication } = batch[0]!;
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
      const store = new LifecycleStore(db,undefined,guard);
      const parts = [...sources.values()];
      const acquisitionId = initial.acquisition;
      store.stage({ acquisitionId, versionId:version.id, transferId:parts[0]!.transferId,
        releaseId:parts[0]!.releaseId, sources:parts, items:[{itemId:version.item,files:objects}] });
      sealTransfers(db,jobId,acquisitionId,version.id,parts,guard);
      const versions = new VersionStore(db);
      const scope = attemptScope(acquisitionId);
      const {wanted} = store.assertStaged(acquisitionId,version.id);
      if (!versions.promote({version:version.id,wanted,verified:[version.item],quality:"initial",fence:{scope,revision:0}}))
        throw Error("Changed ordered publication");
      versions.close(scope,version.id);
    },
    notify(notice: Notice) { queueNotice(db,jobId,target,notice,guard,"Podible"); },
  };
  return { current,media };
}
