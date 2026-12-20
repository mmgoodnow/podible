import { defineMethod, defineRouter } from "./framework";
import { TorrentStewardship, type StewardshipAdapters } from "../media/torrent-stewardship";
import { stewardshipStatusParamsSchema, stewardshipStatusSchema, stewardshipCollectParamsSchema,
  stewardshipCollectResultSchema } from "../media/torrent-stewardship-types";
import type { RpcContext } from "./shared";

export type StewardshipStores = ConstructorParameters<typeof TorrentStewardship>[0];

export function createStewardshipRouter(adapters: StewardshipAdapters = {}) {
  return defineRouter({
    status: defineMethod({ auth: "admin", readOnly: true,
      summary: "Read one bounded combined page of private-torrent observations and title links; never collects or writes on page load.",
      paramsSchema: stewardshipStatusParamsSchema, resultSchema: stewardshipStatusSchema,
      handler: (ctx: RpcContext<StewardshipStores>, input) => new TorrentStewardship(ctx.repo, adapters).status(input),
    }),
    collect: defineMethod({ auth: "admin",
      summary: "Read the next bounded private Transmission batch and persist sanitized observations; never sends control commands.",
      paramsSchema: stewardshipCollectParamsSchema, resultSchema: stewardshipCollectResultSchema,
      handler: (ctx: RpcContext<StewardshipStores>, input) => new TorrentStewardship(ctx.repo, adapters).collect(input),
    }),
  });
}
export const stewardshipRouter = createStewardshipRouter();
