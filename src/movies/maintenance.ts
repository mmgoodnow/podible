import type { WorkerContext } from "../worker/context";
import { reconcileVideoLibrary } from "../worker/video-maintenance";
import { configuredMovieServices } from "./runtime";
import { movieRoots } from "./acquisition-input";
import { publishMovieVersion, reconcileMovieView } from "./publication";

export async function reconcileMovies(ctx: WorkerContext): Promise<"done"> {
  const repo = ctx.repo.movies;
  if (!repo.hasTargets()) return "done";
  const settings = ctx.getSettings();
  const roots = movieRoots(settings.movies.managedRoot, settings.movies.plexViewPath);
  const { library } = ctx.movieServices ?? configuredMovieServices(settings, ctx.modelProvider, ctx.repo);
  return reconcileVideoLibrary(ctx, {
    repo, roots,
    verify: input => publishMovieVersion({ repo, roots, library, ...input }),
    reconcile: active => reconcileMovieView(repo, roots, active),
    scan: () => library.scan(),
  });
}
