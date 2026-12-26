import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { itemJobs } from "../persistence/jobs";
import { requireCatalogHost } from "../family-host";
import { crossSeed } from "../persistence/transfers";
import { requestItems, reuseItems, upgradeItems, withdrawItems } from "../../application/items";
import { familyFor } from "../../media/item-family";
import { familyById, familyByStorage, linkedFamilies, type FamilyRegistration } from "../../media/formats";
import { discoverSeed, seedListings } from "../../media/reuse-items";
import { itemsRouter } from "../../rpc/items-router";
import { bind, type RpcServices } from "./binding";

export function bindings(db: Database, queue: JobStore, itemServices?: RpcServices["itemServices"]) {
  requireCatalogHost(itemServices);
  const registrations = itemServices?.registrations ?? linkedFamilies.descriptors;
  const jobs = itemJobs(db, queue);
  // Only this codec accepts an opaque catalog ID. Product requests require
  // their own validated inputs and cannot enter via items.request.
  function provider(binding: FamilyRegistration) {
    if (binding.adapter !== "ordered") throw Error("Unsupported or ambiguous media family");
    const entry = familyFor(itemServices?.families, binding.family);
    if (entry.sources.family !== binding.family) throw Error("Mismatched catalog binding");
    return entry;
  }
  const seeds = crossSeed(db, queue.writeFence(db));
  const discovery = {
    ...methods(queue, "transaction", "getJobStatus", "createJob"),
    itemJobs: methods(jobs, "owned", "seedScope", "family"),
    crossSeed: methods(seeds, "optimisticRegistration", "hasRegistration", "saveReceipt", "attemptsForOffer",
        "seedReceipt"),
  };
  const { routes } = itemsRouter;
  const ownedProvider = (userId: number) => (id: string) => {
    const { workId } = jobs.owned(id, userId);
    return provider(familyByStorage(jobs.family(workId), registrations));
  };
  const requireRegisteredFamily = (userId: number) => (id: string) => {
    const { workId } = jobs.owned(id, userId);
    const declaration = itemServices?.lifecycle?.find(entry => entry.identity.storageFamily === jobs.family(workId));
    if (!declaration) return void ownedProvider(userId)(id);
    if (!declaration.entries.some(entry => entry.work.workId === workId)) throw Error("Unknown catalog work");
  };
  return [
    bind(routes.request, requestItems, ({ userId }, { family, catalogId }) => {
      const declaration = itemServices?.lifecycle?.find(entry => entry.identity.family === family);
      if (declaration) {
        const entry = declaration.entries.find(row => row.catalogId === catalogId);
        if (!entry) throw Error("Unknown catalog work");
        return {
          resolve: async () => entry.work,
          requestMine: work => jobs.request(userId, declaration.identity.storageFamily, work),
        };
      }
      function registered() {
        const binding = familyById(family, registrations);
        return { binding, catalog: provider(binding) };
      }
      return {
        resolve: id => registered().catalog.resolve(id),
        requestMine(work) {
          const { binding } = registered();
          if (work.items.some(item => !binding.formats.some(format => format === item.format)))
            throw Error("Mismatched catalog item format");
          return jobs.request(userId, binding.storageFamily, work);
        },
      };
    }),
    bind(routes.upgrade, upgradeItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      upgradeMine: id => jobs.change(id, userId, "upgrade"),
    })),
    bind(routes.reuse, reuseItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      discoverMine(id) {
        const entry = ownedProvider(userId)(id);
        return discoverSeed(discovery, {
          registrations, sources: seedListings(entry.sources),
          client: itemServices?.client && { id: itemServices.client.id }, discover: itemServices?.discover,
        }, id, userId);
      },
    })),
    bind(routes.withdraw, withdrawItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      withdrawMine: id => jobs.change(id, userId, "withdraw"),
    })),
  ];
}
