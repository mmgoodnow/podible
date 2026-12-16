import type { TvInspection } from "./inspection";
import { playableVideoMember } from "@podible/video/containers";
import { acceptCandidate } from "@podible/engine/rules";
import { assertDownloadBinding } from "../worker/attach-download";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { durableStep } from "../worker/context";
import { factsFromVideoProbe } from "@podible/video/probe";
import { evaluateVideoQuality } from "@podible/video/quality";
import { adoptVideoMembers, probeVideoMembers } from "../worker/video-import";
import { validateTvImportPlan } from "./agents";
import { completeTvSource, tvSourceFiles } from "./source-reuse";
import { eligibleTvSeasonPlan } from "./season-promotion";

import type { TvRun } from "./acquisition-input";
import type { transfer } from "./acquisition-transfer";

export function importStages(run: TvRun) {
  const {
    ctx, job, services, inspections, acquisition, repo, target, entry, intake, promotion,
    settings, roots, expected, active, emit, promotionSelection, stopPromotion, snapshot,
    episodes, policy,
  } = run;
  const inspect = async (downloaded: Evidence<ReturnType<typeof transfer>["download"]>, prior?: TvInspection) => {
    const { attempt, prefix, skipFileIndexes, prepared, releaseEvidence, reusable } = downloaded;
    const source = await durableStep(ctx, `${prefix}:source-evidence`, () => {
      active();
      ctx.repo.crossSeed.saveTvProof(acquisition.id, job.id, prefix, prepared.source);
      return prepared.source;
    });
    if (ctx.repo.releaseHealth.isOfferBlocked({ key: source.offerKey, infoHash: source.ref.nativeId }))
      return new RejectedRelease("blocked", source.offerKey, source.ref.nativeId);
    const { sourceRoot } = await tvSourceFiles(source, services.client, settings.tv.managedRoot);
    const { ref } = source;
    const state: TvInspection | undefined = inspections && (prior ?? {
      acquisitionId: acquisition.id, downloadId: repo.torrent(ref.clientId, ref.nativeId)?.id ?? 0,
      v: 1, revision: target.revision, configuration: expected, source, episodeIds: snapshot.episodeIds,
      attempt, prefix, reusable, skipFileIndexes, probes: {}, fileIds: {},
    });
    if (state) {
      checkBinding(state);
      if (!prior) inspections!.save(state);
    }
    emit(`${attempt}:verifying`, "verifying", "Checking playable streams and exact episode coverage");
    const { files, incompleteProbe } = await probeVideoMembers({
      ctx, prefix, active, manifest: source.manifest.files, files: prepared.files, skip: skipFileIndexes,
      probe: file => services.probe(file), probes: state?.probes ?? {},
      async checkpoint() {
        if (!state) return;
        inspections!.save(state);
        await inspections!.afterBatch?.("probes");
      },
    });
    const inspectFiles = async () => {
      if (state?.plan) return validateTvImportPlan(state.plan, files, episodes, entry);
      const result = validateTvImportPlan(await services.decider(entry).inspect({ entry, episodes, policy, offer: releaseEvidence, files,
        allowDecisions: !promotion && !reusable && attempt === 0 && !incompleteProbe &&
          source.manifest.files.filter(file => playableVideoMember(file.path)).length === 1 }), files, episodes, entry);
      active();
      ctx.repo.transaction(() => {
        repo.decision(acquisition.id, { ...intake, releaseTitle: releaseEvidence.title, provider: releaseEvidence.provider, plan: result, attempt });
        if (state) { state.plan = result; inspections!.save(state); }
      });
      return result;
    };
    const plan = await durableStep(ctx, `${prefix}:inspect`, inspectFiles);
    if (promotion) {
      const selection = promotionSelection();
      if (!selection) return stopPromotion("TV season scope changed during import; existing episodes retained");
      const observation = await services.client.inspect(ref);
      if (observation.integrityError || !completeTvSource(source, observation) ||
          !eligibleTvSeasonPlan(selection, plan, files, source.manifest.files.filter(file => playableVideoMember(file.path)).length)) {
        emit(`${prefix}:promotion-ineligible`, "retained", "Pack is incomplete or would regress selected episode quality; existing episodes retained");
        return new RejectedRelease("coverage", releaseEvidence.key, ref.nativeId);
      }
    }
    const eligible = plan.files.filter((mapping) => {
      const file = files.find((candidate) => candidate.index === mapping.fileIndex);
      return file && acceptCandidate("imported", {
        eligibility: evaluateVideoQuality(policy, factsFromVideoProbe(file.probe, mapping.facts)).eligibility,
        // Ordinary batches fill gaps; a season replacement must pass eligibleTvSeasonPlan above.
        improvesOrRepairs: () => true,
      });
    });
    if (!eligible.length) {
      active();
      const torrent = repo.torrent(ref.clientId, ref.nativeId);
      if (torrent && files.length && !incompleteProbe && !skipFileIndexes.length)
        repo.recordEpisodeRejection(acquisition.id, prefix, torrent.id, releaseEvidence.key, snapshot.episodeIds);
      emit(`${prefix}:invalid`, "replacing", plan.reason);
      return new RejectedRelease(reusable ? "reuse" : "invalid-files", releaseEvidence.key, ref.nativeId);
    }
    return { source, sourceRoot, ref, prefix, files, eligible, plan, releaseEvidence, state };
  };

  const claim = async (inspection: Evidence<typeof inspect>) => {
    const { source, sourceRoot, ref, prefix, files, eligible, plan, releaseEvidence, state } = inspection;
    ctx.repo.releaseHealth.assertEligible(source.offerKey, ref.nativeId);
    if (inspection.state) checkBinding(inspection.state);
    const stored = await adoptVideoMembers({
      ctx, prefix, active, manifest: source.manifest.files, sourceRoot, contentRoot: roots.contentRoot,
      managedRoot: settings.tv.managedRoot, read: () => services.client.files(ref),
      selected: eligible.map(mapping => files.find(file => file.index === mapping.fileIndex)!),
      batched: snapshot.batchAdoption, fileIds: state?.fileIds ?? {},
      checkpoint() { if (state) inspections!.save(state); },
      afterBatch: () => inspections?.afterBatch?.("adopt") ?? Promise.resolve(),
    });
    const content = stored.map((file,i) => ({ ...file, episodeIds: eligible[i]!.episodeIds }));
    ctx.repo.releaseHealth.assertEligible(source.offerKey, ref.nativeId);
    if (inspection.state) checkBinding(inspection.state);
    const facts = {
      identityVerified: true, plan, provider: releaseEvidence.provider, releaseTitle: releaseEvidence.title, selectedOfferKey: releaseEvidence.key,
      source, attemptKey: prefix,
    };
    const versionId = await durableStep(ctx, `${prefix}:version`, () => { active(); return repo.recordVersion(acquisition.id, facts, content); });
    return { prefix, versionId, ref };
  };

  function checkBinding(state: TvInspection) {
    active();
    if (state.source.ref.clientId !== services.client.id) throw new Error("TV client changed");
    assertDownloadBinding({ records: repo, client: services.client, owner: "Podible TV",
      downloadId: state.downloadId, location: state.source.location, infoHash: state.source.ref.nativeId,
      linked: () => repo.acquisitionDownloads(state.acquisitionId) });
  }

  return { inspect, claim, checkBinding };
}
