import { durableStep, type WorkerContext } from "../worker/context";
import { prepareVideoStorage, assertVideoStorage } from "../media/video-storage";
import { tvRoots, reconcileTvView, publishTvVersion } from "./publication";
import { configuredTvServices } from "./runtime";
import { recoverPublications } from "../media/publication";
import { reconcileWithdrawals } from "../media/transfer-controls";

/** Repair declarative views without searching titles or evicting seed data. */
export async function reconcileTv(ctx: WorkerContext): Promise<"done"> {
  if (!ctx.repo.tv.hasTargets()) return "done";
  const settings = ctx.getSettings(), repo = ctx.repo.tv;
  const roots = tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath);
  const services = ctx.tvServices ?? configuredTvServices(settings, ctx.modelProvider, ctx.repo);
  const active = () => { ctx.assertOperationActive?.(); ctx.execution?.assertActive(); };
  await durableStep(ctx, "tv-maintenance:storage", () => prepareVideoStorage(ctx.repo, roots.contentRoot));
  await assertVideoStorage(ctx.repo, roots.contentRoot);
  await reconcileWithdrawals(services.client, "Podible TV", repo, active);
  await recoverPublications(repo.publications(), async publication => {
    const ownerId = repo.version(publication.version_id)?.acquisitionId;
    const owned = repo.acquisitions(publication.target_id).some((acquisition) => acquisition.id === ownerId && !acquisition.finished_at && acquisition.job_id &&
      ["queued", "running"].includes(ctx.repo.getJob(acquisition.job_id)?.status ?? ""));
    if (owned) return;
    await durableStep(ctx, `tv-maintenance:publication:${publication.target_id}`, async () => {
      active();
      const selected = repo.activeEpisodes(publication.target_id).some((episode) => episode.version_id === publication.version_id);
      if (selected) await publishTvVersion({ repo, roots, library: services.library, targetId: publication.target_id, versionId: publication.version_id, assertActive: active });
      else repo.abortPublication(publication.target_id, publication.version_id);
    });
  }, () => durableStep(ctx, "tv-maintenance:views", async () => {
    active(); await assertVideoStorage(ctx.repo, roots.contentRoot);
    await reconcileTvView(repo, roots, active);
    active();
    await services.library.scan();
  }));
  return "done";
}
