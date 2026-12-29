import type { Database } from "bun:sqlite";
import path from "node:path";
import { readlinkSync } from "node:fs";
import { sql, typedAll } from "@podible/database";
import { torrentLocation } from "@podible/lifecycle/registration";
import { managedRoots, rootIds } from "../../media/managed-roots";
import { managedPaths } from "../../media/managed-storage";
import { readManagedObject } from "../../media/managed-object";
import { observeRecoveryMount, recoveryContained, recoveryDigest, recoveryDirectory, recoveryIdentity,
  recoveryStat } from "../../media/recovery-filesystem";
import { SettingsStore } from "../settings-store";

export type Binding = {
  file:string; path:string; size:number; transfer:string; clientId:string; infoHash:string; location:string;
};

// Both the original registration and later consumers are references to
// files. A registration can be retired while its object remains selected.
export function fileBindings(db:Database, files:readonly string[], transfers:readonly string[]) {
  return typedAll(db,sql<Binding>`
    SELECT x.file_id AS file,f.path,f.size_bytes AS size,x.transfer_id AS transfer,
      t.client_id AS clientId,t.native_id AS infoHash,t.location_json AS location
    FROM lifecycle_transfer_files x JOIN lifecycle_files f ON f.id=x.file_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id AND t.registration_id IS NOT NULL
    WHERE x.file_id IN (SELECT value FROM json_each(${JSON.stringify(files)}))
      OR x.transfer_id IN (SELECT value FROM json_each(${JSON.stringify(transfers)}))
    ORDER BY x.file_id,x.transfer_id LIMIT 5001`);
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
    const {source}=proof;
    const projected=proof.kind==="projection" && source.startsWith(directory+path.sep);
    const observation={id:recoveryDigest(object),presence:proof.presence,revision:recoveryDigest([mount.evidence,proof])};
    if (!projected || status==="retired") return {object,observation,status};
    const parent=recoveryDirectory(path.dirname(source));
    const stat=parent?recoveryStat(source):null;
    const presence=(!parent?"unknown":!stat?"missing":stat.isSymbolicLink() && readlinkSync(source)===object?"present":"unknown") as
      "unknown"|"missing"|"present";
    // A pending retirement changes administrative status, not the path.
    // Omitting that transition keeps the actual claim valid under its own fence.
    const projection={id:recoveryDigest(source),presence,revision:recoveryDigest([
      row,observation,recoveryIdentity(stat),parent && recoveryIdentity(recoveryStat(path.dirname(source))),
    ])};
    return {object,observation,status,source,projection};
  };
}
