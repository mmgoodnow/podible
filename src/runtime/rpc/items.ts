import { requestItems, reuseItems, upgradeItems, withdrawItems } from "../../application/items";
import { familyFor } from "../../media/item-family";
import { discoverSeed } from "../../media/reuse-items";
import { itemsRouter } from "../../rpc/items-router";
import { bind, type RpcServices } from "./binding";

type Sources = Parameters<typeof discoverSeed>[0] & {
  itemJobs: Pick<import("../../db/lifecycle/item-jobs").ItemJobs, "request" | "change">;
};

export function bindings(source: Sources, { itemServices }: RpcServices) {
  const { routes } = itemsRouter;
  const jobs = source.itemJobs;
  const requireRegisteredFamily = (userId: number) => (id: string) => {
    const { workId } = jobs.owned(id, userId);
    familyFor(itemServices?.families, jobs.family(workId));
  };
  return [
    bind(routes.request, requestItems, ({ userId }, { family }) => ({
      resolve: id => familyFor(itemServices?.families, family).resolve(id),
      requestMine: work => jobs.request(userId, family, work),
    })),
    bind(routes.upgrade, upgradeItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      upgradeMine: id => jobs.change(id, userId, "upgrade"),
    })),
    bind(routes.reuse, reuseItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      discoverMine: id => discoverSeed(source, itemServices!, id, userId),
    })),
    bind(routes.withdraw, withdrawItems, ({ userId }) => ({
      requireRegisteredFamily: requireRegisteredFamily(userId),
      withdrawMine: id => jobs.change(id, userId, "withdraw"),
    })),
  ];
}
