import { addIntent, transferIntent } from "./acquisition-state";
import path from "node:path";
import { videoTransfer } from "../worker/attach-download";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { randomUUID } from "node:crypto";
import { z } from "zod";

import type { MovieRun } from "./acquisition-input";
import type { search } from "./acquisition-search";

export function transfer(run: MovieRun, canReplace:ReturnType<typeof search>["canReplace"]) {
  const {
    job, services, repo, acquisition, target, settings, roots, configuration, manual, initial,
  } = run;
  const layout = { rootId: "movies", owner: "Podible Movies", contentRoot: roots.contentRoot,
    downloadRoot: path.join(settings.movies.managedRoot, "downloads") };
  const { register, observe } = videoTransfer(run, "movie", layout, settings.movies.maximumReleaseBytes,
    manual.manualOffer ? undefined : () => services.search(run.movie));
  type Resuming = z.infer<typeof addIntent> & { prefix: string };
  const attach = async (release: Evidence<ReturnType<typeof search>["select"]> | Resuming) => {
    const { attempt, prefix, offer } = release;
    const { selection } = release;
    const registered = await register(release, release, {
      pin(location, cache) {
        run.assertChoice();
        const adding = addIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id, targetId: target.id,
          revision: target.revision, configuration, clientId: services.client.id, location, cache, attempt, offer, selection });
        repo.decision(acquisition.id, { ...manual, attempt, selection, adding });
      },
      bind(_ref, location, downloadId, metadata, shared) {
        const transfer = transferIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id,
          targetId: target.id, downloadId, configuration, revision: target.revision, attempt, fileId: randomUUID(),
          shared, location, offer, selection, metadata });
        repo.decision(acquisition.id, { ...manual, attempt, selection, transfer });
      },
    });
    return registered instanceof RejectedRelease ? registered : { attempt, prefix, offer, selection, ...registered };
  };

  type Attachment = Omit<Evidence<typeof attach>, "offer"> & { offer: { key: string; title: string } };
  const download = async (attachment: Attachment) => {
    const rejected = await observe(attachment, attachment, {
      recover: initial.lossRecoveryKeys?.includes(attachment.offer.key),
      stallStep: "stall", stallMs: services.timing?.stallMs,
      observation: { canReplace: () => canReplace(attachment.attempt, attachment.ref.nativeId) },
    });
    return rejected ?? attachment;
  };

  return { layout, attach, download };
}
