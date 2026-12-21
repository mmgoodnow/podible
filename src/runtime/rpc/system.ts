import { health, server } from "../../application/system";
import { systemRouter } from "../../rpc/system-router";
import { bindPrivate, type RpcServices } from "./binding";

type Sources = {
  getHealthSummary(): { jobs: Record<string, number>; releases: Record<string, number>; queueSize: number };
};

export function bindings(sources: Sources, { startTime }: RpcServices) {
  const routes = systemRouter.routes;
  return [
    bindPrivate(routes.health, health, ({ isAdmin }) => ({
      dependencies: isAdmin ? {
        readCounts() {
          const { jobs, releases, queueSize } = sources.getHealthSummary();
          return { jobs: { ...jobs }, releases: { ...releases }, queueSize };
        },
      } : {},
      input: {},
      present: result => result,
    })),
    bindPrivate(routes.server, server, () => ({
      dependencies: { startTime }, input: {}, present: result => result,
    })),
  ];
}
