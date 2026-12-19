import { assertSeedMembers, verifySeedLayout } from "../media/cross-seed-monitor";
import { downloadDirectory } from "../media/transfer-manager";
import { verifyOriginalMembers } from "./member-import";
import { downloadLocation, sameFiles, itemRetirementReview } from "../media/transfer-controls";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { ItemCommand, ItemServices, Transfer } from "../media/item-family";
import type { Scope } from "./acquisition-operation";

export function retire(ctx:Scope["ctx"], jobs: ItemJobs, command: ItemCommand, services: ItemServices, active: () => void) {
  const { workId,id } = command;
  const store = jobs.retirement;
  const review = (transfer:Transfer,due?:number) => ({
    due,...itemRetirementReview(services,{
      transfer,operationId:id,store,workId,assertActive:active,
      directory() {
        const owner = ctx.repo.crossSeed.registrationOwner(transfer);
        const location = store.seedOnly(transfer.id)
          ? owner && ctx.repo.crossSeed.optimisticRegistration(owner)?.location : downloadLocation(transfer);
        if (!location) throw Error("Missing registration location");
        return downloadDirectory({downloadRoot:services.storage.downloadRoot,rootId:"items"},location);
      },
      async verify(members,files) {
        if (!store.seedOnly(transfer.id)) return verifyOriginalMembers(services.storage,transfer,members,files);
        const seeds = ctx.repo.crossSeed;
        const owner = seeds.registrationOwner(transfer);
        const seed = owner && seeds.optimisticRegistration(owner);
        if (!seed || !seeds.ownsOptimisticRegistration(owner) ||
            ctx.repo.reuseTorrent(transfer)?.transfer_id !== transfer.id ||
            !sameFiles(seed.plan.sources.map(({id,path,size})=>({id,path,sizeBytes:size})),files))
          throw Error("Reuse requires the exact active files");
        const downloads = await verifySeedLayout(ctx,seed,"items",services.storage.downloadRoot);
        assertSeedMembers(downloads,seed,members);
      },
      files:() => jobs.registrationFiles(transfer.id),
    }),
  });
  return {intent:"retire" as const,pending:store.pending(workId,id).map(t => review(t)),inventories:[() => {
    active();
    return store.reviews(workId).map(({transfer,due}) => review(transfer,due));
  }]};
}
