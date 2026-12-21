import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { itemJobs } from "../persistence/jobs";
import { requireCatalogHost } from "../family-host";
import { crossSeed } from "../persistence/transfers";
import { requestItems, reuseItems, upgradeItems, withdrawItems } from "../../application/items";
import { familyFor } from "../../media/item-family";
import { discoverSeed } from "../../media/reuse-items";
import { itemsRouter } from "../../rpc/items-router";
import { bind, type RpcServices } from "./binding";

export function bindings(db: Database, queue: JobStore, itemServices?: RpcServices["itemServices"]) {
  requireCatalogHost(itemServices);
  const catalogs = itemServices?.families.map(entry => ({
    family: entry.family,
    resolve: (id: string) => entry.resolve(id),
    rank: entry.rank.bind(entry),
    position: entry.position?.bind(entry),
    sources: {listings: entry.sources.listings.bind(entry.sources)},
  })) ?? [];
  const jobs = itemJobs(db, queue);
  const seeds = crossSeed(db, queue.writeFence(db));
  const discovery = {
    transaction: queue.transaction.bind(queue),
    getJobStatus: queue.getJobStatus.bind(queue),
    createJob: queue.createJob.bind(queue),
    itemJobs: { owned: jobs.owned.bind(jobs), seedScope: jobs.seedScope.bind(jobs), family: jobs.family.bind(jobs) },
    crossSeed: {
      optimisticRegistration: seeds.optimisticRegistration.bind(seeds),
      hasRegistration: seeds.hasRegistration.bind(seeds),
      saveReceipt: seeds.saveReceipt.bind(seeds),
      attemptsForOffer: seeds.attemptsForOffer.bind(seeds),
      seedReceipt: seeds.seedReceipt.bind(seeds),
    },
  };
  const { routes } = itemsRouter;
  const requireRegisteredFamily = (userId: number) => (id: string) => {
    const { workId } = jobs.owned(id, userId);
    familyFor(catalogs, jobs.family(workId));
  };
  return [
    bind(routes.request, requestItems, ({ userId }, { family }) => {
      const catalog = catalogs.find(entry => entry.family === family);
      function registered() {
        if (!catalog) throw Error("Unsupported or ambiguous media family");
        return catalog;
      }
      return {
        resolve: id => registered().resolve(id),
        requestMine: work => jobs.request(userId, registered().family, work),
      };
    }),
    bind(routes.upgrade, upgradeItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      upgradeMine: id => jobs.change(id, userId, "upgrade"),
    })),
    bind(routes.reuse, reuseItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      discoverMine: id => discoverSeed(discovery, {
        families: catalogs, client: itemServices?.client && {id: itemServices.client.id}, discover: itemServices?.discover,
      }, id, userId),
    })),
    bind(routes.withdraw, withdrawItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      withdrawMine: id => jobs.change(id, userId, "withdraw"),
    })),
  ];
}
