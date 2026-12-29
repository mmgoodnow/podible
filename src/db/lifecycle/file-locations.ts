import type { Database } from "bun:sqlite";
import path from "node:path";
import { readlinkSync } from "node:fs";
import { createHash } from "node:crypto";
import { observedTransfer } from "@podible/lifecycle/publication-facts";
import { sql, typedAll, typedGet } from "@podible/database";
import { torrentLocation } from "@podible/lifecycle/registration";
import { managedRoots, rootIds } from "../../media/managed-roots";
import { managedPaths } from "../../media/managed-storage";
import { readManagedObject } from "../../media/managed-object";
import { observeRecoveryMount, recoveryContained, recoveryDigest, recoveryDirectory, recoveryIdentity,
  recoveryStat } from "../../media/recovery-filesystem";
import { SettingsStore } from "../settings-store";

export type Binding = {
  file:string; path:string; size:number; transfer:string; clientId:string; infoHash:string; location:string;
  consumer:string|null; registration:number; offer:string;
};

// Both the original registration and later consumers are references to
// files. A registration can be retired while its object remains selected.
export function fileBindings(db:Database, files:readonly string[], transfers:readonly string[],publisher?:string) {
  return typedAll(db,sql<Binding>`
    SELECT x.file_id AS file,f.path,f.size_bytes AS size,x.transfer_id AS transfer,
      t.client_id AS clientId,t.native_id AS infoHash,t.location_json AS location,
      t.registration_id AS registration,t.offer_key AS offer,
      (SELECT json_group_array(json_array(s.registration_no,s.operation_id) ORDER BY s.registration_no,s.operation_id)
        FROM lifecycle_seed_files s WHERE s.file_id=x.file_id AND s.transfer_id=x.transfer_id HAVING count(*)>0) AS consumer
    FROM lifecycle_transfer_files x JOIN lifecycle_files f ON f.id=x.file_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL
    WHERE (x.file_id IN (SELECT value FROM json_each(${JSON.stringify(files)}))
      OR x.transfer_id IN (SELECT value FROM json_each(${JSON.stringify(transfers)})))
      AND (${publisher ?? null} IS NULL OR EXISTS(
        SELECT 1 FROM lifecycle_version_files m JOIN lifecycle_publications p USING(version_id,item_id)
        WHERE m.file_id=x.file_id AND p.status='active' AND p.publisher_id=${publisher ?? null}))
    ORDER BY x.file_id,x.transfer_id LIMIT 5001`);
}

// The sealed observation supplies the client identity and original member
// names. A graph edge alone never grants permission to create a path.
export function boundTransfer(db:Database,row:Binding) {
  const owner=typedGet(db,sql<{id:string}>`SELECT acquisition_id AS id FROM lifecycle_source_observations
    WHERE kind='transfer' AND ref=${row.transfer} ORDER BY sequence DESC,position DESC,acquisition_id LIMIT 1`);
  const t=owner && observedTransfer(db,owner.id,row.transfer);
  const location=torrentLocation(JSON.parse(row.location));
  if (t?.id===row.transfer && t.identity===row.infoHash && t.release===row.offer && t.registration &&
      t.authority==="managed" && t.protection==="read-only" && t.placement.client===row.clientId &&
      t.placement.target===location.relativePath) return t;
}

// Resolve a stored location through the configured mount, never through a
// symlink supplied by the torrent. Only the receipt can name a projection.
export function fileLocations(db:Database) {
  const store=new SettingsStore(db);
  const settings=store.readSettings();
  return (row:Binding)=>{
    const {clientId,infoHash}=row;
    const status=store.registrations.review({clientId,infoHash}).status;
    if (!settings || !row.location) return;
    const location=torrentLocation(JSON.parse(row.location));
    const rootId=rootIds.find(id=>id===location.rootId);
    if (!rootId || row.transfer!=="torrent:"+clientId+":"+infoHash) return;
    const root=managedRoots[rootId].storageRoot(settings);
    const {downloadRoot,contentRoot}=managedPaths(rootId,root);
    const object=path.resolve(contentRoot,row.path);
    if (!object.startsWith(contentRoot+path.sep)) return;
    const modern=/^[a-f0-9]{64}\./.test(path.basename(object)) ||
      /^[a-f0-9]{64}$/.test(path.basename(path.dirname(object)));
    if (!modern) return;
    const mount=observeRecoveryMount(store,rootId==="books"?contentRoot:root,rootId==="books"?"objects":rootId);
    if (mount.state!=="verified" || mount.contentRoot!==contentRoot) throw Error("Unknown content mount");
    const proof=readManagedObject(contentRoot,object,{sizeBytes:row.size, contentOwner:mount.contentId!});
    if (!proof) throw Error("Unverified file binding");
    const directory=recoveryContained(downloadRoot,location.relativePath);
    let source=proof.kind==="projection" && proof.source.startsWith(directory+path.sep) ? proof.source : undefined;
    if (!source && row.consumer) {
      const t=boundTransfer(db,row);
      const id=createHash("sha256").update(JSON.stringify([proof.dev,proof.ino,proof.source])).digest("hex");
      const matches=t?.bindings.filter(b=>b.file===id);
      if (matches?.length===1) {
        const name=t?.members.find(m=>m.index===matches[0]!.index)?.path;
        if (name) source=recoveryContained(directory,name);
      }
    }
    const observation={id:recoveryDigest(object),presence:proof.presence,revision:recoveryDigest([mount.evidence,proof])};
    if (!source || status==="retired") return {object,observation,status};
    const parent=recoveryDirectory(path.dirname(source));
    const stat=parent?recoveryStat(source):null;
    const presence=(!parent?"unknown":!stat?"missing":stat.isSymbolicLink() && readlinkSync(source)===object?"present":"unknown") as
      "unknown"|"missing"|"present";
    // A pending retirement changes administrative status, not the path.
    // Omitting that transition keeps the actual claim valid under its own fence.
    const projection={id:recoveryDigest(source),presence,revision:recoveryDigest([
      row,observation,recoveryIdentity(stat),parent && recoveryIdentity(recoveryStat(path.dirname(source))),
    ])};
    return {object,observation,status,source,projection,identity:{
      device:proof.dev,inode:proof.ino,mtimeNs:proof.mtimeNs,ctimeNs:proof.ctimeNs,
    }};
  };
}
