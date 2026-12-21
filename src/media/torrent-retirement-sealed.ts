import path from "node:path";
import { completeTransmissionSeed } from "./transmission-client";
import { retirementDigest } from "./torrent-retirement-evidence";
import type { Lease } from "@podible/application/capabilities";
import type { CrossSeedRepo } from "./cross-seed-state";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { RetirementStore } from "@podible/lifecycle/retirement";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import { assertSeedMembers, verifySeedLayout } from "./seed-layout-evidence";
import { downloadDirectory } from "./transfer-manager";
import { readCanonicalDownload, finalizedCanonicalObject } from "./canonical-download";
import { inspectDownloadMembers } from "./download-members";
import { validateDaemonBinding, type RetirementDaemonSnapshot } from "./torrent-retirement-transmission";
import { downloadLocation, sameFiles, type Qualification } from "./transfer-controls";
import type { ItemServices } from "./item-family";
import type { Transfer } from "@podible/application/item-command";

// Sealed downloads and optimistic registrations use different vault layouts.
// Neither a file list nor a catalog match proves ownership of that layout.
type SealedInventory = {
  itemJobs: Pick<ItemJobs, "registrationFiles"> & { retirement: Pick<RetirementStore, "seedOnly" | "removal"> };
  crossSeed: Pick<CrossSeedRepo, "registrationOwner" | "optimisticRegistration" | "ownsOptimisticRegistration">;
  reuseTorrent(ref: { clientId: string; nativeId: string }): ReturnType<TorrentRecordsRepo["get"]>;
};
export function sealedRegistration(ctx: { repo: SealedInventory } & Lease,
  services: Pick<ItemServices, "storage" | "ownershipTag"> & { client: {id: string} }, workId:string, transfer:Transfer, operationId:string) {
  const {clientId,nativeId} = transfer, {repo} = ctx;
  if (clientId!==services.client.id) throw Error("Registration client changed");
  const jobs = repo.itemJobs, store = jobs.retirement;
  const removal = store.removal(workId,transfer,operationId);
  function seed() {
    const owner = repo.crossSeed.registrationOwner(transfer);
    const record = owner && repo.crossSeed.optimisticRegistration(owner);
    if (!record || repo.reuseTorrent(transfer)?.transfer_id!==transfer.id)
      throw Error("Reuse requires the exact active files");
    return record;
  }
  const directoryForTransfer = () => downloadDirectory({downloadRoot:services.storage.downloadRoot,rootId:"items"},
    store.seedOnly(transfer.id) ? seed().location : downloadLocation(transfer));
  const directory = directoryForTransfer(), owner = services.ownershipTag;
  const binding = {clientId,hash:nativeId,directory,owner,bindingDigest:retirementDigest([transfer.id,directory,owner])};
  return {
    binding, prior:removal.prior, advance:removal.advance, includeFiles:true,
    async qualify(current:RetirementDaemonSnapshot):Promise<Qualification<NonNullable<typeof removal.prior>>> {
      if (!current.record) return {kind:"blocked",blocker:"missing-dispatch"};
      const row = validateDaemonBinding(binding,current);
      if (!row.labels.includes("Podible Seed Only") || !row.files?.length ||
          row.fileStats?.length !== row.files.length || row.fileStats.some(file => file.wanted))
        throw Error("Transfer mode changed");
      if (!completeTransmissionSeed(row) || row.files.some(file => file.bytesCompleted !== file.length) ||
          row.files.reduce((sum,file)=>sum+file.length,0) !== row.totalSize)
        return {kind:"blocked",blocker:"incomplete-transfer"};
      const files = jobs.registrationFiles(transfer.id);
      const registration = store.seedOnly(transfer.id) ? seed() : null;
      const members = row.files.map(({name,length},index) => {
        if (path.isAbsolute(name) || /[\\\x00-\x1f]/.test(name) || name.split("/").some(part => !part || part==="." || part===".."))
          throw Error("Invalid registration member");
        return {index,path:path.join(directory,name),size:length};
      });
      return {
        kind:"present",obligation:"minimum",seedFloor:() => 0,
        async verifyFiles() {
          const {downloadRoot:downloads,contentRoot} = services.storage;
          if (registration) {
            if (!repo.crossSeed.ownsOptimisticRegistration(registration.operationId) ||
                !sameFiles(registration.plan.sources.map(({id,path,size})=>({id,path,sizeBytes:size})),files))
              throw Error("Reuse requires the exact active files");
            assertSeedMembers(await verifySeedLayout(ctx,registration,"items",downloads),registration,members);
            return;
          }
          const plan = await readCanonicalDownload(contentRoot,directory);
          if (!plan?.sealed || plan.infoHash!==nativeId || plan.clientId!==clientId ||
              members.some(member=>plan.files[member.index]?.size!==member.size)) throw Error("Registration inventory changed");
          await inspectDownloadMembers({contentRoot,downloads,sourceRoot:directory,files:members,manifest:plan.files});
          const originals = plan.files.flatMap(f=>f.relativePath
            ? [{id:f.id,path:path.join(contentRoot,f.relativePath),sizeBytes:f.size}] : []);
          if (!sameFiles(originals,files)) throw Error("Registration inventory changed");
          for (const file of files) {
            const proof = await finalizedCanonicalObject(contentRoot,file.path,directory);
            if (proof?.id!==file.id || proof.sizeBytes!==file.sizeBytes) throw Error("Registration file changed");
          }
        },
        plan:proof => removal.plan(proof,current.identityDigest),
        eligible:value => removal.eligible(value) && sameFiles(files,jobs.registrationFiles(transfer.id)) && directoryForTransfer() === directory &&
          (!registration || retirementDigest(seed())===retirementDigest(registration)),
        async validateCandidate(_,fresh) {
          if (JSON.stringify(fresh.record?.files) !== JSON.stringify(row.files) ||
              JSON.stringify(fresh.record?.fileStats) !== JSON.stringify(row.fileStats))
            throw Error("Registration members changed");
        },
      };
    },
  };
}
