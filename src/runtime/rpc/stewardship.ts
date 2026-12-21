import { collectStewardship, stewardshipStatus } from "../../application/stewardship";
import { TorrentStewardship, type StewardshipAdapters } from "../../media/torrent-stewardship";
import { stewardshipRouter } from "../../rpc/stewardship-router";
import { bind, type RpcServices } from "./binding";

type Sources = ConstructorParameters<typeof TorrentStewardship>[0];

export function bindings(source: Sources, _services: RpcServices, adapters: StewardshipAdapters = {}) {
  const { routes } = stewardshipRouter;
  const service = new TorrentStewardship(source, adapters);
  return [
    bind(routes.status, stewardshipStatus, () => ({ observations: page => service.status(page) })),
    bind(routes.collect, collectStewardship, () => ({ collectBatch: operationId => service.collect({ operationId }) })),
  ];
}
