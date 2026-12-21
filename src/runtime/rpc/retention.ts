import type { output } from "zod";
import { auditMovie, evictMovie, previewMovies, retentionStatus } from "../../application/retention";
import { previewRetention, queueMovieEviction, retentionAdapters, type RetentionAdapters } from "../../media/retention-policy";
import {
  RetentionResourceNotFoundError, RetentionService, type RetentionResourceDetail, type retentionStatusSchema,
} from "../../media/retention-service";
import { retentionRouter } from "../../rpc/retention-router";
import { bind, type RpcServices } from "./binding";

type Sources = Parameters<typeof queueMovieEviction>[0];

export function bindings(source: Sources, _services: RpcServices, adapters: RetentionAdapters = {}) {
  const { routes } = retentionRouter;
  const inspector = () => new RetentionService(source, retentionAdapters(adapters));
  return [
    bind(routes.status, retentionStatus<output<typeof retentionStatusSchema>>, () => ({
      inspectPage: page => inspector().status(page),
    })),
    bind(routes.audit, auditMovie<RetentionResourceDetail>, () => ({
      async inspect(key) {
        try { return await inspector().audit(key); }
        catch (error) {
          if (error instanceof RetentionResourceNotFoundError) return null;
          throw error;
        }
      },
    })),
    bind(routes.preview, previewMovies, () => ({ preview: input => previewRetention(source, adapters, input) })),
    bind(routes.evict, evictMovie, () => ({ revalidateAndQueue: input => queueMovieEviction(source, input, adapters) })),
  ];
}
