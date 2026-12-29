import { settings } from "./accounts";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { contentLoss, recoveryCommands, retention } from "./lifecycle";
import { readRecoveryInventory } from "./queries";
import { movies, tv } from "./video";
import { sql, typedAll } from "@podible/database";
import { repairSeedView } from "../../media/cross-seed-monitor";
import { withRegistrationLock } from "../../media/torrent-use";
import { recoveryDigest } from "../../media/recovery-filesystem";
import type { TorrentClient } from "../../media/torrent-client";
import { symlinkSync } from "node:fs";
import { publicationDecision } from "@podible/lifecycle/engine-decision";
import { observedTransfer } from "@podible/lifecycle/publication-facts";
import { RecoveryService } from "../../media/recovery";
import { fileBindings, fileLocations } from "../../db/lifecycle/file-locations";
import { recoveryPolicies } from "../../media/recovery-policy";
import { familyByStorage } from "@podible/application/formats";
import type { RootId } from "../../media/managed-roots";

export function recoveryService(db:Database,jobs:LibraryStore,itemServices?:ConstructorParameters<typeof RecoveryService>[1]) {
  return new RecoveryService({
    ...methods(jobs, "transaction", "admit", "schedule", "getJobStatus", "latestDiscovery",
      "discoveryDecision"),
    ...methods(settings(db),"getJsonState","readSettings"),
    readRecoveryInventory: readRecoveryInventory(db),
    recoveryCommands: methods(recoveryCommands(db, jobs.writeFence(db)), "operation", "bind", "receipt", "record"),
    contentLoss: methods(contentLoss(db, jobs), "inventory", "plan", "authorize", "invalidate"),
    retention: methods(retention(db), "get"),
    movies: methods(movies(db), "target", "movie", "version"),
    tv: methods(tv(db), "publicationViewRows"),
  }, itemServices,jobs.familyIdentities);
}

type RepairConnection = {
  root: string;
  rootId: RootId;
  client: Pick<TorrentClient, "id" | "inspect"> & Parameters<typeof repairSeedView>[0]["client"];
};

// The existing hourly maintenance lease bounds this scan. Walk selected
// objects in pages, never hash payloads or poll the daemon on the healthy path.
export async function observeLibraryFiles(db:Database, jobs:LibraryStore, root:RootId, check:()=>void, connect:()=>RepairConnection) {
  const service=recoveryService(db,jobs);
  const config=settings(db,check);
  const handled=new Set<string>();
  let after="";
  for (;;) {
    check();
    const rows=typedAll(db,sql<{file:string;item:string;family:string;acquisition:string;transfer:string;target:number|null}>`
      SELECT f.file_id AS file,min(f.item_id) AS item,o.acquisition_id AS acquisition,o.transfer_id AS transfer,w.family,
        tv.target_id AS target
      FROM lifecycle_publications p JOIN lifecycle_version_files f USING(version_id,item_id)
      JOIN lifecycle_items i ON i.id=p.item_id JOIN lifecycle_works w ON w.id=i.work_id
      JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
      JOIN lifecycle_transfers t ON t.id=o.transfer_id
      LEFT JOIN lifecycle_tv_items tv ON tv.item_id=p.item_id
      WHERE p.status='active' AND t.location_json->>'$.rootId'=${root} AND f.file_id>${after}
      GROUP BY f.file_id ORDER BY f.file_id LIMIT 64`);
    if (!rows.length) return;
    const bindings=fileBindings(db,rows.map(r=>r.file),[]);
    if (bindings.length>5000) throw Error("Unbounded managed registration lookup");
    const locate=fileLocations(db);
    for (const row of rows) {
      check();
      const binding=bindings.find(b=>b.transfer===row.transfer && b.file===row.file);
      if (!binding) continue;
      let found;
      try { found=locate(binding); }
      catch (error) { if (error instanceof Error && error.name==="SQLiteError") throw error; continue; }
      if (!found) continue;
      if (found.observation.presence==="missing") {
        const {adapter}=familyByStorage(row.family,jobs.familyIdentities);
        const key=recoveryPolicies[adapter].address(row);
        const id=JSON.stringify(key);
        if (!handled.has(id)) service.recoverMissing(key);
        handled.add(id);
        continue;
      }
      if (found.status!=="idle" || !found.projection || found.projection.presence==="unknown") continue;
      const revision=recoveryDigest([row.transfer,found.observation.revision,found.projection.id]);
      const key="seed-repair:"+revision;
      const phase=config.getJsonState<string>(key) ?? "";
      if (!phase && found.projection.presence==="present") continue;
      const transfer=observedTransfer(db,row.acquisition,row.transfer);
      if (transfer?.authority!=="managed" || transfer.protection!=="read-only" ||
          transfer.identity!==binding.infoHash || !transfer.registration) continue;
      const {client,rootId,root:directory}=connect();
      if (client.id!==binding.clientId || rootId!==root || directory!==transfer.placement.root) continue;
      const ref={clientId:binding.clientId,nativeId:binding.infoHash};
      const fresh=()=>{
        check();
        const current=fileBindings(db,[row.file],[]).find(b=>b.transfer===row.transfer);
        const f=current && fileLocations(db)(current);
        if (!f?.source || f.status!=="idle" || !f.projection || f.projection.presence==="unknown" ||
            recoveryDigest([row.transfer,f.observation.revision,f.projection.id])!==revision)
          throw Error("Changed registration or managed object");
        return f;
      };
      const missing=()=>({leaf:found.source!,restore(){
        const f=fresh();
        if (f.projection!.presence==="missing") symlinkSync(f.object,f.source!);
      }});
      await withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},()=>repairSeedView({
        client,ref,phase,revision,missing:found.projection!.presence==="missing"?[missing()]:[],
        read:()=>client.inspect(ref),
        guard(current) {
          fresh();
          if (current.registrationDigest!==transfer.registration || current.ref.nativeId!==ref.nativeId ||
              current.ref.clientId!==ref.clientId || current.location.rootId!==rootId ||
              current.location.relativePath!==transfer.placement.target || !current.seedOnly || current.state==="downloading")
            throw Error("Changed seed protection");
        },
        async layout(absent) {
          if (fresh().projection!.presence==="present") return;
          if (!absent) throw Error("Missing seed link");
          absent.push(missing());
        },
        async mismatch() { throw Error("Unverified stored media"); },
        repair:{
          pending:()=>phase,
          save:(_,value)=>config.setJsonState(key,value),
          authorize:(_,repair)=>jobs.transaction(()=>{
            const action=publicationDecision({kind:"view-observed",target:row.transfer,revision,mount:"verified",
              content:"present",view:"missing",wanted:true,blocked:false},
              {db,id:crypto.randomUUID(),repair}).action;
            if (action!=="repair-view") throw Error("Unapproved transfer repair");
          }),
        },
      }));
    }
    if (rows.length<64) return;
    after=rows.at(-1)!.file;
    await Bun.sleep(0);
  }
}
