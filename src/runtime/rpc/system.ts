import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { getHealthSummary } from "../persistence/queries";
import { health, server } from "../../application/system";
import { systemRouter } from "../../rpc/system-router";
import { bindPrivate } from "./binding";

export function bindings(db: Database, jobs: JobStore, startTime: number) {
  const summary = getHealthSummary(db, jobs);
  const routes = systemRouter.routes;
  return [
    bindPrivate(routes.health, health, ({ isAdmin }) => ({
      dependencies: isAdmin ? {
        readCounts() {
          const { jobs, releases, queueSize } = summary();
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
