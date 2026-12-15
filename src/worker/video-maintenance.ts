import { recoverPublications, withPublicationLock, type PublicationRecovery } from "../media/publication";
import { reconcileWithdrawals } from "../media/transfer-controls";
import { assertVideoStorage, prepareVideoStorage } from "../media/video-storage";
import { assertWorkerActive, durableStep, type WorkerContext } from "./context";

type Maintenance = {
  repo: WorkerContext["repo"]["movies" | "tv"];
  roots: { contentRoot: string; viewRoot: string };
  client: Parameters<typeof reconcileWithdrawals>[0];
  owner: string;
  verify(input: {targetId:number; versionId:number; assertActive():void; recovery:PublicationRecovery}): Promise<boolean>;
  reconcile(active: () => void): Promise<unknown>;
  scan(): Promise<void>;
};

/** Repair existing views only. A retry must read today's intents, not replay
 * an old list after a publisher has resumed or another batch has staged. */
export async function reconcileVideoLibrary(ctx: WorkerContext, input: Maintenance): Promise<"done"> {
  const {repo,roots,client,owner} = input;
  const active = () => assertWorkerActive(ctx);
  await durableStep(ctx, "video:storage", () => prepareVideoStorage(ctx.repo, roots.contentRoot));
  await assertVideoStorage(ctx.repo, roots.contentRoot);
  await reconcileWithdrawals(client, owner, repo, active);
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
      return () => input.verify({targetId,versionId,assertActive:active,recovery:{
        stage: stage => repo.transaction(() => decision() === "verify" ? stage() : false),
        finish: validate => repo.transaction(() => {
          if (decision() !== "verify") return false;
          validate?.();
          repo.clearPublication(targetId,versionId);
          return true;
        }),
      }});
    }
  }, async () => {
    active();
    await assertVideoStorage(ctx.repo, roots.contentRoot);
    await input.reconcile(active);
    active();
    await input.scan();
  });
  return "done";
}
