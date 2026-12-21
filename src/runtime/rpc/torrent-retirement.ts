import type { output } from "zod";
import { previewRetirement, retirementIntent } from "../../application/torrent-retirement";
import { TorrentRetirement, type TorrentRetirementAdapters } from "../../media/torrent-retirement";
import { createOrphanRetirementFence } from "../../media/torrent-retirement-admission";
import type { RetirementIntentView, retirementPreviewSchema } from "../../media/torrent-retirement-types";
import { torrentRetirementRouter } from "../../rpc/torrent-retirement-router";
import { bind, type RpcServices } from "./binding";

type Sources = ConstructorParameters<typeof TorrentRetirement>[0];

export function bindings(source: Sources, _services: RpcServices, adapters: TorrentRetirementAdapters = {}) {
  const { routes } = torrentRetirementRouter;
  return [
    bind(routes.preview, previewRetirement<output<typeof retirementPreviewSchema>>, () => ({
      reviewOrphans: page => new TorrentRetirement(source, {
        ...adapters,
        fence: adapters.fence ?? createOrphanRetirementFence(source, {
          globalMaintenanceHeld: () => false, readIdentityDigest: adapters.readIdentityDigest,
        }),
      }).preview(page),
    })),
    bind(routes.get, retirementIntent<RetirementIntentView>, () => ({
      findIntent: id => new TorrentRetirement(source, adapters).get(id),
    })),
  ];
}
