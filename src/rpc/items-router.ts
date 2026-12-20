import { discoverSeed } from "../media/reuse-items";
import { z } from "zod";
import { catalogWork } from "@podible/application/item-command";
import { familyFor } from "../media/item-family";
import { defineMethod, defineRouter } from "./framework";
import type { RpcContext } from "./shared";
import type { Access } from "../runtime/store-ports";

export type ItemsStores = Access<"itemJobs">
  & Parameters<typeof discoverSeed>[0];

const resultSchema = z.strictObject({ requestId: z.string().uuid(), jobId: z.number().int().positive().nullable() });
function change(action: "upgrade" | "reuse" | "withdraw", summary: string) {
  return defineMethod({
    auth: "user", summary, paramsSchema: z.strictObject({ requestId: z.string().uuid() }), resultSchema,
    handler(ctx: RpcContext<ItemsStores>,{ requestId }) {
      const jobs = ctx.repo.itemJobs;
      const user = ctx.session!.user_id;
      const { workId } = jobs.owned(requestId,user);
      familyFor(ctx.itemServices?.families,jobs.family(workId));
      if (action==="reuse") return discoverSeed(ctx.repo,ctx.itemServices!,requestId,user);
      return jobs.change(requestId,user,action);
    },
  });
}

export const itemsRouter = defineRouter({
  request: defineMethod({
    auth:"user", summary:"Request catalog items and share any pending acquisitions.",
    paramsSchema: z.strictObject({ family:z.string().min(1).max(64), catalogId:z.string().min(1).max(512) }),
    resultSchema,
    async handler(ctx: RpcContext<ItemsStores>,{ family,catalogId }) {
      const adapter = familyFor(ctx.itemServices?.families,family);
      const work = catalogWork.parse(await adapter.resolve(catalogId));
      return ctx.repo.itemJobs.request(ctx.session!.user_id,family,work);
    },
  }),
  upgrade: change("upgrade","Look for a better version while keeping the current one available."),
  reuse: change("reuse","Check for a seed-only registration of the existing files."),
  withdraw: change("withdraw","Withdraw only this user's request."),
});
