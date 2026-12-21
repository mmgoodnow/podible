import { publishMovieVersion, reconcileMovieView, type MovieLibrary } from "../movies/publication";
import { publishTvVersion, reconcileTvView, type TvLibrary } from "../tv/publication";
import { recoverPublications, withPublicationLock, type PublicationRequest, type ViewRoots } from "../media/publication";
import type { PendingPublication } from "../db/lifecycle/publications";
import type { SyncTransactionCallback } from "../db-transaction";

type Recovery = {
  transaction<T>(action: SyncTransactionCallback<T>): T;
  publications(): PendingPublication[];
  publicationRecovery(row: PendingPublication): "abort" | "verify" | "wait" | "gone";
  abortPublication(target: number, version: number): void;
  clearPublication(target: number, version: number): void;
};

type RecoveryRequest = PublicationRequest & { recovery: NonNullable<PublicationRequest["recovery"]> };
type Maintenance<R, L> = {
  hasTargets(): boolean;
  active(): void;
  roots(): ViewRoots;
  prepareStorage(): Promise<void>;
  assertStorage(): Promise<void>;
  catalog: R;
  library: L;
};

// A retry reads today's intents, not an old list from before another publisher resumed.
function maintenance<R extends Recovery, L extends {scan(): Promise<void>}>(
  publish: (input: RecoveryRequest & {repo: R; library: L}) => Promise<boolean>,
  reconcile: (repo: R, roots: ViewRoots, active: () => void) => Promise<unknown>,
) {
  return async (task: Maintenance<R, L>): Promise<"done"> => {
    if (!task.hasTargets()) return "done";
    const {catalog:repo, library, active} = task;
    const roots = task.roots();
    active();
    await task.prepareStorage();
    await task.assertStorage();
    active();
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
        return () => publish({repo,roots,library,targetId,versionId,assertActive:active,recovery:{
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
      await task.assertStorage();
      await reconcile(repo, roots, active);
      active();
      await library.scan();
    });
    return "done";
  };
}

type MovieRecovery = Omit<Parameters<typeof publishMovieVersion>[0]["repo"], "selectVersion"> & Recovery;
type TvRecovery = Omit<Parameters<typeof publishTvVersion>[0]["repo"], "promotePublication"> & Recovery;

export const reconcileMovies = maintenance<MovieRecovery, MovieLibrary>(publishMovieVersion, reconcileMovieView);
export const reconcileTv = maintenance<TvRecovery, TvLibrary>(publishTvVersion, reconcileTvView);
