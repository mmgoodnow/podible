import { publicationIntent, readMovieIntake } from "./acquisition-state";
import { fileClaims, acceptCandidate } from "@podible/engine/rules";
import path from "node:path";
import { type Evidence } from "@podible/engine/acquisition";
import { randomUUID } from "node:crypto";
import { durableStep } from "../worker/context";
import { assertVideoStorage } from "../media/video-storage";
import { adoptContentFile } from "../media/content-store";
import { evaluateVideoQuality } from "@podible/video/quality";
import { factsFromVideoProbe } from "@podible/video/probe";
import type { MovieFileCandidate } from "./operations";
import { inspectVideoMembers } from "../media/video-members";
import { playableVideoMember } from "@podible/video/containers";

import type { MovieRun } from "./acquisition-input";
import type { transfer } from "./acquisition-transfer";

export function importStages(run: MovieRun) {
  const {
    ctx, job, services, repo, acquisition, target, movie, settings, roots, configuration,
    active, manual, policy, current, replacingNukedCurrent, improvesOrRepairs, emit, excluded,
    retry,
  } = run;
  const inspect = async (source: Evidence<ReturnType<typeof transfer>["download"]>) => {
    const { attempt, prefix, ref, sourceRoot, metadata, offer, selection } = source;
    emit(
      `${attempt}:verify`,
      "verifying",
      "Probing completed media and checking the selected movie",
    );
    const files = await durableStep(ctx, `${prefix}:probe`, async () => {
      const clientFiles = await services.client.files(ref);
      await inspectVideoMembers({ managedRoot: settings.movies.managedRoot, sourceRoot,
        files: clientFiles, manifest: metadata.files });
      const result: MovieFileCandidate[] = [];
      for (const file of clientFiles) {
        const expected = metadata.files[file.index]!;
        if (!playableVideoMember(path.extname(file.path))) continue;
        active();
        try {
          result.push({
            index: file.index,
            name: expected.path,
            sizeBytes: expected.size,
            probe: await services.probe(file.path),
          });
        } catch {
          /* A bad sample must not prevent inspecting the main movie. */
        }
      }
      return result;
    });
    const inspected = await durableStep(ctx, `${prefix}:inspect`, async () => {
      const result = await services.decider.inspect({
        movie,
        policy,
        offer,
        files,
        selection,
        allowDecisions: attempt === 0 && !current && !manual?.manualOffer && !replacingNukedCurrent() &&
          metadata.files.filter(file => playableVideoMember(file.path)).length === 1,
      });
      active();
      repo.decision(acquisition.id, {
        ...manual,
        selection,
        transfer: readMovieIntake(repo.acquisition(acquisition.id)!.decision_json)?.transfer,
        importDecision: result,
        attempt,
      });
      return result;
    });
    if (!files.some(file => file.index === inspected.fileIndex)) {
      retry.feedDownloadFailed = Boolean(manual?.feedOffers);
      excluded.add(offer.key);
      emit(
        `${attempt}:invalid-content`,
        "replacing",
        inspected.reason || "No verified main movie in this release",
      );
      return "retry" as const;
    }
    const item = { media: "movie", id: movie.id };
    const chosen = fileClaims([item], files, file => file.index)(inspected.fileIndex!, [item]);
    const facts = factsFromVideoProbe(chosen.probe, inspected.facts);
    const assessed = evaluateVideoQuality(policy, facts);
    if (!acceptCandidate("imported", {
      eligibility: assessed.eligibility, improvesOrRepairs: () => improvesOrRepairs(facts),
      blocked: ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash }),
    })) {
      if (assessed.eligibility !== "eligible")
        retry.feedDownloadFailed = Boolean(manual?.feedOffers);
      excluded.add(offer.key);
      emit(
        `${attempt}:invalid-quality`,
        "retained",
        assessed.reasons.join("; ") ||
          "Probed release is not an improvement; kept the current movie",
      );
      return "retry" as const;
    }
    return { prefix, attempt, ref, sourceRoot, chosen, facts, offer, downloadId: source.control.downloadId };
  };

  const claim = async (inspection: Evidence<typeof inspect>) => {
    const { prefix, attempt, ref, sourceRoot, chosen, facts, offer, downloadId } = inspection;
    const fileIdentity = await durableStep(ctx, `${prefix}:file-identity`, () => {
      const receipt = readMovieIntake(repo.acquisition(acquisition.id)!.decision_json)?.transfer;
      return receipt?.downloadId === downloadId ? receipt.fileId : randomUUID();
    });
    const content = await durableStep(ctx, `${prefix}:adopt`, async () => {
      active();
      await assertVideoStorage(ctx.repo, roots.contentRoot);
      const file = (await services.client.files(ref)).find(
        (entry) => entry.index === chosen.index,
      );
      if (!file) throw new Error("Selected client file disappeared");
      return adoptContentFile({
        contentRoot: roots.contentRoot,
        sourceRoot,
        sourcePath: file.path,
        fileId: fileIdentity,
        expectedSize: chosen.sizeBytes,
        assertActive: active,
      });
    });
    const versionId = await durableStep(ctx, `${prefix}:version`, () => {
      active();
      return ctx.repo.transaction(() => {
        const versionId = repo.recordVersion(acquisition.id, facts, [
          { ...content, probe: chosen.probe },
        ]);
        if (!repo.version(versionId)?.files.some((file) => file.id === content.id))
          throw new Error("Movie version belongs to another import attempt; source identity was not changed");
        ctx.repo.releaseHealth.bindMovieVersionSource(versionId, downloadId);
        const publication = publicationIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id,
          targetId: target.id, versionId, downloadId, offerKey: offer.key, configuration, attempt, revision: target.revision });
        const decision = repo.acquisition(acquisition.id)!.decision_json;
        repo.decision(acquisition.id, { ...JSON.parse(decision ?? "{}"), transfer: undefined, publication });
        return versionId;
      });
    });
    return { prefix, attempt, ref, versionId, offer };
  };

  return { inspect, claim };
}
