import type { Database } from "bun:sqlite";
import path from "node:path";
import { readlinkSync } from "node:fs";
import { createHash } from "node:crypto";
import { torrentLocation } from "@podible/lifecycle/registration";
import { managedRoots, rootIds } from "./managed-roots";
import { managedPaths } from "./managed-storage";
import { readManagedObject } from "./managed-object";
import { observeRecoveryMount, recoveryContained, recoveryDigest, recoveryDirectory, recoveryIdentity,
  recoveryStat } from "./recovery-filesystem";
import { SettingsStore } from "../db/settings-store";
import { boundTransfer, type Binding } from "../db/lifecycle/file-locations";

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
    // An independent regular member has no physical edge to this object.
    // The pressure audit still has to verify every seed byte and daemon
    // registration before it can make any removal decision.
    if (!row.consumer && stat?.isFile() && stat.size===BigInt(row.size) &&
        (String(stat.dev)!==proof.dev || String(stat.ino)!==proof.ino))
      return {object,observation,status};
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
