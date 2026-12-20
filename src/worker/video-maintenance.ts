import type { Access } from "../runtime/store-ports";
import type { WorkerTask } from "./context";
import type { AppSettings } from "@podible/application/settings-schema";
import { movieRoots } from "../movies/acquisition-input";
import { publishMovieVersion, reconcileMovieView } from "../movies/publication";
import { configuredMovieServices } from "../movies/runtime";
import { publishTvVersion, reconcileTvView, tvRoots } from "../tv/publication";
import { configuredTvServices } from "../tv/runtime";
import { recoverPublications, withPublicationLock, type PublicationRequest, type ViewRoots } from "../media/publication";
import { assertVideoStorage, prepareVideoStorage } from "../media/video-storage";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";

type Catalog = Access<"movies" | "tv">;
type Maintenance<K extends keyof Catalog> = WorkerTask<K | "getJsonState" | "setJsonState" | "transaction" | "registrationCache">;

// A retry reads today's intents, not an old list from before another publisher resumed.
function maintenance<K extends "movies" | "tv", Library extends { scan(): Promise<void> }>(screen: {
  key: K;
  roots(root: string, view: string): ViewRoots;
  library(ctx: Maintenance<K>, settings: AppSettings): Library;
  publish(input: PublicationRequest & { repo: Catalog[K]; library: Library }): Promise<boolean>;
  reconcile(repo: Catalog[K], roots: ViewRoots, active: () => void): Promise<unknown>;
}) {
  return async (ctx: Maintenance<K>): Promise<"done"> => {
    const repo = ctx.repo[screen.key];
    if (!repo.hasTargets()) return "done";
    const settings = ctx.getSettings();
    const { managedRoot, plexViewPath } = settings[screen.key];
    const roots = screen.roots(managedRoot, plexViewPath);
    const library = screen.library(ctx, settings);
    const active = () => assertWorkerActive(ctx);
    active();
    await prepareVideoStorage(ctx.repo, roots.contentRoot);
    await assertVideoStorage(ctx.repo, roots.contentRoot);
    await recoverPublications(repo.publications(), async row => {
      const {target_id:targetId,version_id:versionId} = row;
      const decision = () => {
        active();
        return repo.publicationRecovery(row);
      };
      const action = repo.transaction(decision);
      if (action === "abort") {
        await withPublicationLock(roots.viewRoot, async () => repo.transaction(() => {
          if (decision() === "abort") repo.abortPublication(targetId,versionId);
        }));
      } else if (action === "verify") {
        return () => screen.publish({repo,roots,library,targetId,versionId,assertActive:active,recovery:{
          stage: stage => repo.transaction(() => decision() === "verify" ? stage() : false),
          finish: () => repo.transaction(() => {
            if (decision() !== "verify") return false;
            repo.clearPublication(targetId,versionId);
            return true;
          }),
        }});
      }
    }, async () => {
      active();
      await assertVideoStorage(ctx.repo, roots.contentRoot);
      await screen.reconcile(repo, roots, active);
      active();
      await library.scan();
    });
    return "done";
  };
}

export const reconcileMovies = maintenance({
  key: "movies", roots: movieRoots, publish: publishMovieVersion, reconcile: reconcileMovieView,
  library: (ctx, settings) => (ctx.movieServices ?? configuredMovieServices(settings, ctx.modelProvider, ctx.repo)).library,
});

export const reconcileTv = maintenance({
  key: "tv", roots: tvRoots, publish: publishTvVersion, reconcile: reconcileTvView,
  library: (ctx, settings) => (ctx.tvServices ?? configuredTvServices(settings, ctx.modelProvider, ctx.repo)).library,
});
