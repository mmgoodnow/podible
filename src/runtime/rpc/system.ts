import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { getHealthSummary } from "../persistence/queries";
import { health, server } from "../../application/system";
import { systemRouter } from "../../rpc/system-router";
import { bindFields } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, startTime: number) {
  const summary = getHealthSummary(db, jobs);
  const routes = systemRouter.routes;
  return [
    bindFields(routes.health, health, [], ({ isAdmin }) => isAdmin ? {
      readCounts() {
        const { jobs, releases, queueSize } = summary();
        return { jobs: { ...jobs }, releases: { ...releases }, queueSize };
      },
    } : {}),
    bindFields(routes.server, server, [], () => ({ startTime })),
  ];
}
