import { publicationIntent, readMovieIntake } from "./acquisition-state";
import { fileClaims, acceptCandidate } from "@podible/engine/rules";
import { fingerprint } from "../media/ranking";
import type { InspectionProgress } from "../worker/transfer-wait";
import type { MovieInspection } from "./acquisition-state";
import { adoptVideoMembers, probeVideoMembers } from "../worker/video-import";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { durableStep } from "../worker/context";
import { evaluateVideoQuality } from "@podible/video/quality";
import { factsFromVideoProbe } from "@podible/video/probe";
import { inspectDownloadMembers } from "../media/download-members";
import { playableVideoMember } from "@podible/video/containers";

import type { MovieRun } from "./acquisition-input";
import type { transfer } from "./acquisition-transfer";

export function importStages(run: MovieRun, inspections?: InspectionProgress<MovieInspection>) {
  const {
    ctx, job, services, repo, acquisition, target, movie, settings, roots, configuration,
    active, manual, policy, current, replacingNukedCurrent, improvesOrRepairs, emit,
  } = run;
  const binding = () => readMovieIntake(repo.acquisition(acquisition.id)!.decision_json)?.transfer ?? null;
  const inspect = async (source: Evidence<ReturnType<typeof transfer>["download"]>) => {
    const { attempt, prefix, ref, sourceRoot, metadata, offer, selection } = source;
    emit(
      `${attempt}:verify`,
      "verifying",
      "Probing completed media and checking the selected movie",
    );
    const receipt = binding();
    if (!receipt || receipt.downloadId !== source.control.downloadId || receipt.metadata.infoHash !== ref.nativeId)
      throw new Error("Movie inspection binding changed");
    const prior = inspections?.resume;
    if (prior && prior.binding !== fingerprint(receipt)) throw new Error("Movie inspection binding changed");
    const members = await services.client.files(ref);
    if (prior && prior.identities.length !== metadata.files.length) throw new Error("Movie inspection inventory changed");
    const identities = await inspectDownloadMembers({ managedRoot: settings.movies.managedRoot, sourceRoot,
      files: members, manifest: metadata.files.map((file,i) => ({...file,identity:prior?.identities[i]})) });
    const state: MovieInspection = prior ?? { v:1, binding:fingerprint(receipt), identities, probes:{} };
    const { files } = await probeVideoMembers({
      ctx, prefix, active, manifest: metadata.files, files: members,
      probe: file => services.probe(file), probes: state.probes,
      async checkpoint() { inspections?.save(state); },
    });
    const inspected = state.plan ?? await durableStep(ctx, `${prefix}:inspect`, async () => {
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
      ctx.repo.transaction(() => {
        if (fingerprint(binding()) !== state.binding) throw new Error("Movie inspection binding changed");
        repo.decision(acquisition.id, { ...manual, selection, transfer:receipt, importDecision:result, attempt });
        state.plan = result;
        inspections?.save(state);
      });
      return result;
    });
    if (!files.some(file => file.index === inspected.fileIndex)) {
      emit(
        `${attempt}:invalid-content`,
        "replacing",
        inspected.reason || "No verified main movie in this release",
      );
      return new RejectedRelease("invalid-files", offer.key, ref.nativeId);
    }
    const item = { media: "movie", id: target.id };
    const chosen = fileClaims([item], files, file => file.index)(inspected.fileIndex!, [item]);
    const facts = factsFromVideoProbe(chosen.probe, inspected.facts);
    const assessed = evaluateVideoQuality(policy, facts);
    if (!acceptCandidate("imported", {
      eligibility: assessed.eligibility, improvesOrRepairs: () => improvesOrRepairs(facts),
      blocked: ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: metadata.infoHash }),
    })) {
      emit(
        `${attempt}:invalid-quality`,
        "retained",
        assessed.reasons.join("; ") ||
          "Probed release is not an improvement; kept the current movie",
      );
      return new RejectedRelease(assessed.eligibility === "eligible" ? "not-improved" : "invalid-files", offer.key, ref.nativeId);
    }
    return { prefix, attempt, ref, sourceRoot, chosen, facts, offer, receipt, state };
  };

  const claim = async (inspection: Evidence<typeof inspect>) => {
    const { prefix, attempt, ref, sourceRoot, chosen, facts, offer, receipt, state } = inspection;
    const {downloadId, fileId, metadata} = receipt;
    const validate = () => {
      active();
      if (fingerprint(binding()) !== state.binding) throw new Error("Movie inspection binding changed");
      ctx.repo.releaseHealth.assertEligible(offer.key, ref.nativeId);
    };
    validate();
    const [content] = await adoptVideoMembers({
      ctx, prefix, active, sourceRoot, contentRoot: roots.contentRoot, managedRoot: settings.movies.managedRoot,
      manifest: metadata.files.map((file,i) => ({...file,identity:state.identities[i]})),
      read: () => services.client.files(ref), selected: [chosen], fileIds: { [chosen.index]: fileId },
    });
    if (!content) throw new Error("Missing movie content");
    const versionId = await durableStep(ctx, `${prefix}:version`, () => {
      active();
      return ctx.repo.transaction(() => {
        validate();
        run.assertChoice();
        const versionId = repo.recordVersion(acquisition.id, facts, [content]);
        if (!repo.version(versionId)?.files.some((file) => file.id === content.id))
          throw new Error("Movie version belongs to another import attempt; source identity was not changed");
        const publication = publicationIntent.parse({ v: 1, jobId: job.id, acquisitionId: acquisition.id,
          targetId: target.id, versionId, downloadId, offerKey: offer.key, configuration, attempt, revision: target.revision });
        const decision = repo.acquisition(acquisition.id)!.decision_json;
        repo.decision(acquisition.id, { ...JSON.parse(decision ?? "{}"), transfer: undefined, publication });
        ctx.repo.releaseHealth.bindMovieVersionSource(versionId, downloadId, offer.key);
        inspections?.clear("acquire");
        return versionId;
      });
    });
    return { attempt, ref, versionId, offerKey:offer.key };
  };

  return { inspect, claim };
}
