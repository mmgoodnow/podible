import type { InspectionProgress } from "../worker/transfer-wait";
import type { MovieInspection } from "./acquisition-state";
import { fingerprint } from "../media/ranking";
import { restoreDownload } from "../worker/attach-download";
import { capacityStop } from "../media/download-capacity";
import { discover, type Program, type Evidence, type Checkpoints } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import type { MovieServices } from "./operations";

import { prepareMovie } from "./acquisition-input";
import { publication } from "./acquisition-publication";
import { search } from "./acquisition-search";
import { transfer } from "./acquisition-transfer";
import { importStages } from "./acquisition-import";

export { movieRoots, movieConfigurationIdentity } from "./acquisition-input";

export async function* planMovie(
  ctx: WorkerContext,
  job: JobRow,
  services: MovieServices,
  inspections?: InspectionProgress<MovieInspection>,
): Program {
  const run = await prepareMovie(ctx, job, services);
  if (!run) return "done";
  const { repo, acquisition, target, configuration, active, pinned, current, emit, history } = run;
  const { publish, stagedVersion, reusableVersion } = publication(run);
  const { select, canReplace } = search(run);
  const { layout, attach, download } = transfer(run,canReplace);
  const { inspect, claim } = importStages(run, inspections);

  const stages = {
    items: [{ media: "movie" as const, id: target.id }], assertActive: active, download, inspect, claim,
    publish, stagedVersion, reusableVersion,
  };
  const { adding, transfer:pending } = pinned;
  if (inspections?.resume && (!pending || fingerprint(pending) !== inspections.resume.binding))
    throw new Error("Movie inspection binding changed");
  const saved = pending && {
    position:pending.attempt, key:pending.offer.key, infoHash:pending.metadata.infoHash,
    async read() {
      if (pending.configuration !== configuration || pending.revision !== target.revision ||
          pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
        throw new Error("Movie transfer no longer matches its request");
      const { metadata, selection, offer, attempt } = pending;
      const attachment = await restoreDownload({
        records:repo, client:services.client, layout, acquisitionId:acquisition.id, assertActive:active,
        linked:() => repo.downloads(target.id,acquisition.id), downloadId:pending.downloadId,
        location:pending.location, infoHash:metadata.infoHash, shared:pending.shared,
      });
      return { ...attachment,attempt,metadata,selection,offer,prefix:`movie:attempt:${attempt}` };
    },
  };
  const checkpoints: Checkpoints<number,Parameters<typeof attach>[0],Parameters<typeof download>[0],Evidence<typeof download>> = {
    history, isBlocked: source => ctx.repo.releaseHealth.isOfferBlocked(source),
    registration: adding && {
      position:adding.attempt, key:adding.offer.key, infoHash:adding.cache.infoHash,
      read(attempt) {
        if (adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
            adding.clientId !== services.client.id || adding.configuration !== configuration || adding.revision !== target.revision)
          throw new Error("Movie registration no longer matches its request");
        return { ...adding, prefix:`movie:attempt:${attempt}` };
      },
    },
    transfer: inspections?.resume ? undefined : saved,
    inspection: inspections?.resume ? saved : undefined,
  };

  yield discover({
    ...stages,
    recovery: {
      transaction: decide => ctx.repo.transaction(decide),
      substitution: run.manual.manualOffer ? "fixed" : "allowed",
      clearAbsentRegistration() {
        if (!adding || repo.acquisition(acquisition.id)?.decision_json !== acquisition.decision_json)
          throw new Error("Movie registration changed during reconciliation");
        repo.decision(acquisition.id, { ...run.manual, attempt:adding.attempt, selection:adding.selection });
      },
      record(rejection,action) {
        inspections?.clear("acquire");
        const committed = history.record(rejection,action);
        if (committed === "stop") {
          emit("manual-rejected",current ? "retained" : "blocked",
            "The selected release couldn't be used. Choose another release to try again.");
          repo.finishAcquisition(acquisition.id);
        }
        return committed;
      },
    },
    discovery:{attempt:position => position},
    select, attach, checkpoints,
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
  return "done";
}
