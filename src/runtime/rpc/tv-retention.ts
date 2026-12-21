import { auditSeason, evictSeason, previewSeasons } from "../../application/tv-retention";
import { TvRetentionService, type TvRetentionAdapters } from "../../media/tv-retention";
import { tvRetentionRouter } from "../../rpc/tv-retention-router";
import { bind, type RpcServices } from "./binding";

type Sources = ConstructorParameters<typeof TvRetentionService>[0];

export function bindings(source: Sources, _services: RpcServices, adapters: TvRetentionAdapters = {}) {
  const { routes } = tvRetentionRouter;
  const service = new TvRetentionService(source, adapters);
  return [
    bind(routes.audit, auditSeason, () => ({ audit: season => service.audit(season) })),
    bind(routes.preview, previewSeasons, () => ({ preview: input => service.preview(input) })),
    bind(routes.evict, evictSeason, () => ({ revalidateAndQueue: input => service.evict(input) })),
  ];
}
