import { restoreDownload } from "../worker/attach-download";
import { acquire, receiveDownload, type Evidence } from "@podible/engine/acquisition";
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
  const { repo, acquisition, target, movie, configuration, active, initial, current, emit, excluded, retry } = run;
  const { publishImport, resume } = publication(run);
  if (await resume()) return "done";
  const { select } = search(run);
  const { layout, attach, download } = transfer(run);
  const { inspect, claim } = importStages(run);

  const stages = {
    items: [{ media: "movie" as const, id: movie.id }], assertActive: active, download, inspect, claim,
    publish: ({ attempt, ref, versionId, offer }: Evidence<typeof claim>) => publishImport(versionId, attempt, offer.key, ref),
  };
  const adding = initial.adding;
  if (adding) {
    if (adding.jobId !== job.id || adding.acquisitionId !== acquisition.id || adding.targetId !== target.id ||
        adding.clientId !== services.client.id || adding.configuration !== configuration || adding.revision !== target.revision)
      throw new Error("Movie registration no longer matches its request");
    const attached = await attach({ ...adding, prefix: `movie:attempt:${adding.attempt}` });
    if (attached === "retry") throw new Error("Cannot reconcile pending movie registration");
    if (await receiveDownload(stages, attached) === "done") return "done";
    excluded.add(adding.offer.key);
  }
  const pending = initial.transfer;
  if (pending) {
    if (pending.configuration !== configuration || pending.revision !== target.revision ||
        pending.jobId !== job.id || pending.acquisitionId !== acquisition.id || pending.targetId !== target.id)
      throw new Error("Movie transfer no longer matches its request");
    const { attempt, metadata, selection, offer } = pending;
    const attachment = await restoreDownload({
      records: repo, client: services.client, layout, acquisitionId: acquisition.id, assertActive: active,
      linked: () => repo.downloads(target.id, acquisition.id), downloadId: pending.downloadId,
      location: pending.location, infoHash: metadata.infoHash, shared: pending.shared,
    });
    if (!ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash })) {
      const outcome = await receiveDownload(stages, {
        ...attachment, attempt, metadata, selection, offer, prefix: `movie:attempt:${attempt}`,
      });
      if (outcome === "done") return "done";
    }
    excluded.add(offer.key);
  }

  return acquire({
    ...stages,
    attempts: [0, 1, 2].slice((pending?.attempt ?? adding?.attempt ?? -1) + 1), select, attach,
    async exhausted() {
      emit(
        "blocked",
        current ? "retained" : "blocked",
        retry.capacityProblem ?? "Acquisition attempts exhausted; inspect releases or retry to search again",
      );
      await durableStep(ctx, "movie:finish-exhausted", () =>
        repo.finishAcquisition(acquisition.id),
      );
      return "done";
    },
  });
}
