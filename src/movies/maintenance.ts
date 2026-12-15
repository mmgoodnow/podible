import { pauseIfUnneeded } from "../media/transfer-controls";
import { torrentLocation } from "../media/torrent-records-schema";
import { durableStep, type WorkerContext } from "../worker/context";
import { movieRoots } from "./acquisition";
import { configuredMovieServices } from "./runtime";
import { prepareVideoStorage, assertVideoStorage } from "../media/video-storage";
import { publishMovieVersion, reconcileMovieView } from "./publication";
import { recoverPublications } from "../media/publication";

export async function reconcileMovies(ctx: WorkerContext): Promise<"done"> {
  const settings = ctx.getSettings();
  if (!ctx.repo.movies.hasTargets()) return "done";
  const roots = movieRoots(
    settings.movies.managedRoot,
    settings.movies.plexViewPath,
  );
  const active = () => { ctx.assertOperationActive?.(); ctx.execution?.assertActive(); };
  await durableStep(ctx, "movies:storage", () =>
    prepareVideoStorage(ctx.repo, roots.contentRoot),
  );
  await assertVideoStorage(ctx.repo, roots.contentRoot);
  const services =
    ctx.movieServices ?? configuredMovieServices(settings, ctx.modelProvider, ctx.repo);
  for (const target of ctx.repo.movies.targets()) {
    if (ctx.repo.movies.activeRequestCount(target.id)) continue;
    for (const torrent of ctx.repo.movies.downloads(target.id)) {
      if (
        torrent.client_id !== services.client.id ||
        !ctx.repo.movies.canPauseWithdrawnDownload(torrent.id)
      )
        continue;
      await durableStep(
        ctx,
        `movies:pause-unrequested:${torrent.id}`,
        () => pauseIfUnneeded(services.client, {
          ref: { clientId: torrent.client_id, nativeId: torrent.native_id },
          location: torrentLocation(JSON.parse(torrent.location_json)), assertActive: active,
          records: ctx.repo.movies, downloadId: torrent.id, owner: "Podible Movies",
        }),
      );
    }
  }
  const pending = await durableStep(ctx, "movies:pending", () =>
    ctx.repo.movies.publications(),
  );
  await recoverPublications(pending, async publication => {
    const target = ctx.repo.movies.target(publication.target_id)!;
    const owners = ctx.repo.movies.acquisitions(target.id);
    const activeOwner = owners.some(
      (entry) =>
        !entry.finished_at &&
        entry.job_id &&
        ["queued", "running"].includes(
          ctx.repo.getJob(entry.job_id)?.status ?? "",
        ),
    );
    if (activeOwner && target.active_version_id !== publication.version_id)
      return;
    await durableStep(
      ctx,
      `movies:recover-publication:${target.id}`,
      async () => {
        active();
        if (
          ctx.repo.movies.target(target.id)?.active_version_id ===
          publication.version_id
        ) {
          await publishMovieVersion({
            repo: ctx.repo.movies,
            roots,
            library: services.library,
            targetId: target.id,
            versionId: publication.version_id,
            assertActive: active,
          });
        } else
          ctx.repo.movies.abortPublication(target.id, publication.version_id);
      },
    );
  }, () => durableStep(ctx, "movies:views", async () => {
    active();
    await assertVideoStorage(ctx.repo, roots.contentRoot);
    await reconcileMovieView(ctx.repo.movies, roots, active);
    active();
    await services.library.scan();
  }));
  // Source discovery is event-driven via RSS; reconciliation only repairs existing views.
  return "done";
}
