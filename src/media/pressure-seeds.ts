import {lstatSync,realpathSync} from "node:fs";
import path from "node:path";
import type {ItemServices} from "./item-family";
import {readCanonicalDownload} from "./canonical-download";
import {downloadDirectory} from "./transfer-manager";
import {retentionDigest} from "./retention-filesystem";
import {completeDaemonRecord} from "./torrent-retirement-transmission";
import {retirementDigest} from "./torrent-retirement-evidence";
import type {RetentionRepo} from "./retention-repo";
import type {RetentionFilePlan} from "./retention-policy-types";
import type { SeedObligation } from "@podible/engine/retention";

type Holding = NonNullable<ReturnType<RetentionRepo["holding"]>>;

function identity(name:string) {
  const stat = lstatSync(name,{bigint:true});
  if (!stat.isFile() || realpathSync(name)!==name) throw Error("Seed is not independent");
  return [stat.dev,stat.ino,stat.size,stat.mtimeNs,stat.ctimeNs].join(":");
}

// A sealed client usually reads through a symlink into content. Only a
// separate, byte-identical regular file can survive removal of that object.
type SeedEvidence = Pick<ItemServices, "storage" | "ownershipTag"> & {
  client: Pick<ItemServices["client"], "id" | "files">;
  retirement: Pick<ItemServices["retirement"], "read">;
};
export async function seedWitness(services:SeedEvidence, holding:Holding, files:readonly RetentionFilePlan[],
  proofs:ReadonlyMap<string,string>) {
  const {client,storage} = services;
  const witnesses = new Map<string,string>();
  const obligations:SeedObligation[] = [];
  const covered = new Set<string>();
  const bindings = new Map(holding.rows.map(row=>[row.nativeId,row]));
  for (const {clientId,nativeId,location,registration} of bindings.values()) {
    if (client.id!==clientId) throw Error("Seed client changed");
    const ref = {clientId,nativeId};
    const root = downloadDirectory({...storage,rootId:"items"},JSON.parse(location));
    const plan = await readCanonicalDownload(storage.contentRoot,root);
    if (!plan?.sealed || !plan.ready || plan.infoHash!==nativeId || plan.clientId!==clientId)
      throw Error("Missing sealed seed inventory");
    const members = await client.files(ref);
    if (members.length!==plan.files.length) throw Error("Incomplete seed layout");
    for (const row of holding.rows.filter(row=>row.nativeId===nativeId)) {
      const index = plan.files.findIndex(f=>f.id===row.id);
      const entry = plan.files[index], file = files.find(f=>f.id===row.id);
      if (!entry || !file || row.clientId!==clientId || row.location!==location || row.registration!==registration ||
          entry.relativePath!==file.relativePath || entry.size!==file.sizeBytes ||
          entry.device!==file.device || entry.inode!==file.inode) throw Error("Seed identity changed");
      const name = path.join(root,entry.path);
      if (members.find(m=>m.index===index)?.path!==name) throw Error("Seed member changed");
      if (!witnesses.has(name)) {
        const token = identity(name);
        if (token.startsWith(file.device+":"+file.inode+":") || await retentionDigest(name)!==proofs.get(file.id))
          throw Error("Seed bytes differ");
        witnesses.set(name,token);
      }
      covered.add(row.id);
    }
    const binding = {clientId,hash:nativeId,directory:root,owner:services.ownershipTag,
      bindingDigest:retirementDigest([clientId,nativeId,root,registration])};
    // The local registration sequence spans clients. A daemon's numeric ID
    // is meaningful only in its own session, never as the SQLite key.
    const snapshot = await services.retirement.read(binding,true);
    const record = completeDaemonRecord(binding,snapshot);
    if (!record.labels.includes("Podible Seed Only") || record.files?.length!==plan.files.length ||
        record.fileStats?.length!==plan.files.length ||
        record.files.reduce((size,f)=>size+f.length,0)!==record.totalSize ||
        record.files.some((f,i)=>f.name!==plan.files[i]!.path || f.length!==plan.files[i]!.size ||
          f.bytesCompleted!==f.length || record.fileStats?.[i]?.wanted!==false)) throw Error("Client seed not verified");
    const id = retirementDigest([binding.bindingDigest,snapshot.identityDigest,snapshot.sessionDigest,record.id]);
    obligations.push({id,remainingSeedableCopies:1,verifiedSecondsSeeded:record.secondsSeeding,
      requiredSecondsSeeded:null,otherRequirements:"unknown"});
  }
  if (!files.length || files.some(f=>!covered.has(f.id))) throw Error("Incomplete seed coverage");
  function verify() {
    for (const [name,token] of witnesses) if (identity(name)!==token) throw Error("Seed changed at removal fence");
  }
  verify();
  return {verify,obligations};
}
