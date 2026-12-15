import { restoreDownload } from "../worker/attach-download";
import { capacityStop } from "../media/download-capacity";
import { searchPositions } from "@podible/engine/choices";
import { acquire, RejectedRelease, type Evidence, type Recovery } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import type { MovieServices } from "./operations";

import { prepareMovie } from "./acquisition-input";
import { publication } from "./acquisition-publication";
import { search } from "./acquisition-search";
import { transfer } from "./acquisition-transfer";
import { importStages } from "./acquisition-import";

export { movieRoots, movieAcquisitionPayloadSchema, movieConfigurationIdentity } from "./acquisition-input";

export async function acquireMovie(
  ctx: WorkerContext,
  job: JobRow,
  services: MovieServices,
): Promise<"done"> {
  const run = await prepareMovie(ctx, job, services);
  if (!run) return "done";
  const { repo, acquisition, target, movie, configuration, active, initial, current, emit, history } = run;
  const { publishImport, resume } = publication(run);
  const { select } = search(run);
  const { layout, attach, download } = transfer(run);
  const { inspect, claim } = importStages(run);

  const stages = {
    items: [{ media: "movie" as const, id: movie.id }], assertActive: active, download, inspect, claim,
    publish: ({ attempt, ref, versionId, offer }: Evidence<typeof claim>) => publishImport(versionId, attempt, offer.key, ref),
  };
  type Saved = Recovery<number, Parameters<typeof attach>[0], Parameters<typeof download>[0], Evidence<typeof download>>;
  async function restore(): Promise<Saved | undefined> {
    const {adding, transfer:pending} = initial;
    if (adding) {
      if (adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
          adding.clientId !== services.client.id || adding.configuration !== configuration || adding.revision !== target.revision)
        throw new Error("Movie registration no longer matches its request");
      return { stage:"register", release:{ ...adding, prefix:`movie:attempt:${adding.attempt}` },
        resumeAfter:adding.attempt };
    }
    if (!pending) return;
    if (pending.configuration !== configuration || pending.revision !== target.revision ||
        pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
      throw new Error("Movie transfer no longer matches its request");
    const { attempt, metadata, selection, offer } = pending;
    const attachment = await restoreDownload({
      records: repo, client: services.client, layout, acquisitionId: acquisition.id, assertActive: active,
      linked: () => repo.downloads(target.id, acquisition.id), downloadId: pending.downloadId,
      location: pending.location, infoHash: metadata.infoHash, shared: pending.shared,
    });
    const cursor = { resumeAfter:attempt };
    const rejected = history.find(offer.key,metadata.infoHash);
    if (rejected) return { ...cursor,stage:"rejected",rejection:rejected };
    if (ctx.repo.releaseHealth.isOfferBlocked({ key:offer.key, infoHash:metadata.infoHash }))
      return { ...cursor,stage:"rejected", rejection: new RejectedRelease("blocked", offer.key, metadata.infoHash) };
    return { ...cursor,stage:"observe",attachment:{
      ...attachment,attempt,metadata,selection,offer,prefix:`movie:attempt:${attempt}`,
    } };
  }

  return acquire({
    ...stages,
    recovery: {
      transaction: decide => ctx.repo.transaction(decide),
      substitution: run.manual.manualOffer ? "fixed" : "allowed",
      record(rejection,action) {
        history.record(rejection,action);
        if (action === "stop") {
          emit("manual-rejected",current ? "retained" : "blocked",
            "The selected release couldn't be used. Choose another release to try again.");
          repo.finishAcquisition(acquisition.id);
        }
      },
    },
    // A fixed choice can reconcile an older pinned transfer, but has no backup slots.
    attempts: run.manual.manualOffer ? [initial.adding?.attempt ?? initial.transfer?.attempt ?? 0] : searchPositions,
    select, attach, resumePublication: resume, restore,
    async exhausted() {
      emit(
        "blocked",
        current ? "retained" : "blocked",
        history.capacityBlocked ? capacityStop : "Acquisition attempts exhausted; inspect releases or retry to search again",
      );
      await durableStep(ctx, "movie:finish-exhausted", () =>
        repo.finishAcquisition(acquisition.id),
      );
      return "done";
    },
  });
}
