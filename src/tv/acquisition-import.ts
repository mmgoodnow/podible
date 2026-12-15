import type { TvInspection } from "./inspection";
import { playableVideoMember } from "@podible/video/containers";
import { acceptCandidate } from "@podible/engine/rules";
import { randomUUID } from "node:crypto";
import { assertDownloadBinding } from "../worker/attach-download";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { promises as fs } from "node:fs";
import path from "node:path";
import { durableStep } from "../worker/context";
import { adoptContentFile } from "../media/content-store";
import { assertVideoStorage } from "../media/video-storage";
import { factsFromVideoProbe } from "@podible/video/probe";
import { evaluateVideoQuality } from "@podible/video/quality";
import { validateTvImportPlan, type TvFileCandidate } from "./agents";
import type { TvContentFile } from "./types";
import { completeTvSource, tvSourceFiles } from "./source-reuse";
import { finalizeCanonicalDownloadFile, readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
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
    const source = snapshot.sourceReuse
      ? await durableStep(ctx, `${prefix}:source-evidence`, () => {
        active();
        ctx.repo.crossSeed.saveTvProof(acquisition.id, job.id, prefix, prepared.source);
        return prepared.source;
      })
      : prepared.source;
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
    const files: TvFileCandidate[] = [];
    let incompleteProbe = false;
    const candidates = prepared.files.filter(file => !skipFileIndexes.includes(file.index) && playableVideoMember(path.extname(file.path)));
    async function probeCandidate(file: typeof candidates[number]) {
      active();
      const probeFile = async () => {
        if (state && Object.hasOwn(state.probes, file.index)) return state.probes[file.index];
        try { return await services.probe(file.path); } catch { return null; }
      };
      // Legacy receipts have no captured file identities. Preserve their names, not their authority over current bytes.
      const probe = snapshot.sourceReuse ? await durableStep(ctx, `${prefix}:probe:${file.index}`, probeFile) : await probeFile();
      if (!snapshot.sourceReuse) await durableStep(ctx, `${prefix}:probe:${file.index}`, () => probe);
      if (state) state.probes[file.index] = probe ?? null;
      const expectedFile = source.manifest.files[file.index]!;
      return probe ? { index: file.index, name: expectedFile.path, sizeBytes: expectedFile.size, probe } : null;
    }
    const probeConcurrency = snapshot.sourceReuse ? 4 : 1;
    for (let i = 0; i < candidates.length; i += probeConcurrency) {
      // Finish all siblings before returning a failure and releasing the run's lanes.
      const batch = await Promise.allSettled(candidates.slice(i, i + probeConcurrency).map(probeCandidate));
      for (const result of batch) {
        if (result.status === "rejected") throw result.reason;
        if (result.value) files.push(result.value);
        else incompleteProbe = true;
      }
      if (state) {
        inspections!.save(state);
        await inspections!.afterBatch?.("probes");
      }
    }
    const inspectFiles = async () => {
      if (state?.plan) return validateTvImportPlan(state.plan, files, episodes, entry);
      const result = validateTvImportPlan(await services.decider(entry).inspect({ entry, episodes, policy, offer: releaseEvidence, files,
        allowDecisions: snapshot.sourceReuse && !promotion && !reusable && attempt === 0 && !incompleteProbe &&
          source.manifest.files.filter(file => playableVideoMember(file.path)).length === 1 }), files, episodes, entry);
      active();
      ctx.repo.transaction(() => {
        repo.decision(acquisition.id, { ...intake, releaseTitle: releaseEvidence.title, provider: releaseEvidence.provider, plan: result, attempt });
        if (state) { state.plan = result; inspections!.save(state); }
      });
      return result;
    };
    const plan = snapshot.sourceReuse ? await durableStep(ctx, `${prefix}:inspect`, inspectFiles) : await inspectFiles();
    if (!snapshot.sourceReuse) await durableStep(ctx, `${prefix}:inspect`, () => plan);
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
      emit(`${prefix}:invalid`, "replacing", plan.reason); return new RejectedRelease("invalid-files", releaseEvidence.key, ref.nativeId);
    }
    return { source, sourceRoot, ref, prefix, files, eligible, plan, releaseEvidence, prepared, state };
  };

  const claim = async (inspection: Evidence<typeof inspect>) => {
    const { source, sourceRoot, ref, prefix, files, eligible, plan, releaseEvidence, prepared } = inspection;
    ctx.repo.releaseHealth.assertEligible(source.offerKey, ref.nativeId);
    if (inspection.state) checkBinding(inspection.state);
    const adoptionSource = await tvSourceFiles(source, services.client, settings.tv.managedRoot);
    const sourceByIndex = new Map(adoptionSource.files.map(file => [file.index, file]));
    const content: TvContentFile[] = [];
    const verifiedPath = async (fileIndex: number) => {
      const selected = sourceByIndex.get(fileIndex);
      const expectedFile = source.manifest.files[fileIndex]!;
      if (!selected || path.resolve(selected.path) !== path.resolve(sourceRoot, expectedFile.path)) throw new Error("Selected TV file changed layout");
      const resolved = await resolveDownloadFile(roots.contentRoot, sourceRoot, selected.path, expectedFile.size);
      const stat = await fs.lstat(resolved.path), identity = expectedFile.identity!;
      if (stat.size !== expectedFile.size || stat.mtimeMs !== identity.mtimeMs || stat.ctimeMs !== identity.ctimeMs || stat.dev !== identity.device || stat.ino !== identity.inode)
        throw new Error("Selected TV file changed after verification");
      return selected.path;
    };
    const batched = snapshot.batchAdoption && eligible.length > 1 && await durableStep(ctx, `${prefix}:adoption-mode`, async () => {
      const reservation = await readCanonicalDownload(roots.contentRoot, sourceRoot);
      if (!reservation?.sealed) return false;
      const objects = new Set(reservation.files.filter(file => file.relativePath).map(file => file.path));
      return eligible.every(mapping => objects.has(source.manifest.files[mapping.fileIndex]!.path));
    });
    if (batched) {
      const size = 4;
      for (let offset = 0; offset < eligible.length; offset += size) {
        const results = await durableStep(ctx, `${prefix}:adopt-group:${offset}`, async () => {
          active(); await assertVideoStorage(ctx.repo, roots.contentRoot);
          // Siblings only finalize distinct reserved files. Drain writes before this effect exits, including on failure.
          const settled = await Promise.allSettled(eligible.slice(offset, offset + size).map(async mapping => {
            active();
            const candidate = files.find(file => file.index === mapping.fileIndex)!;
            const selected = await verifiedPath(mapping.fileIndex);
            const stored = await finalizeCanonicalDownloadFile(roots.contentRoot, sourceRoot, selected, candidate.sizeBytes, active);
            if (!stored) throw new Error("Sealed TV canonical reservation disappeared");
            return { ...stored, probe: candidate.probe, episodeIds: mapping.episodeIds };
          }));
          return settled.map(result => { if (result.status === "rejected") throw result.reason; return result.value; });
        });
        content.push(...results);
        await inspections?.afterBatch?.("adopt");
      }
    } else for (const mapping of eligible) {
      const candidate = files.find((file) => file.index === mapping.fileIndex)!;
      const id = inspection.state?.fileIds[mapping.fileIndex] ??
        await durableStep(ctx, `${prefix}:file-id:${mapping.fileIndex}`, randomUUID);
      if (inspection.state && !inspection.state.fileIds[mapping.fileIndex]) {
        inspection.state.fileIds[mapping.fileIndex] = id;
        inspections!.save(inspection.state);
      }
      const stored = await durableStep(ctx, `${prefix}:adopt:${mapping.fileIndex}`, async () => {
        active(); await assertVideoStorage(ctx.repo, roots.contentRoot);
        return adoptContentFile({ contentRoot: roots.contentRoot, sourceRoot, sourcePath: await verifiedPath(mapping.fileIndex),
          fileId: id, expectedSize: candidate.sizeBytes, assertActive: active });
      });
      if (!snapshot.sourceReuse) {
        // A cached adoption may point at an older copy even when the new source still looks playable.
        const selected = prepared.files.find((file) => file.index === mapping.fileIndex)!;
        await adoptContentFile({ contentRoot: roots.contentRoot, sourceRoot, sourcePath: selected.path,
          fileId: stored.id, expectedSize: candidate.sizeBytes, assertActive: active });
      }
      content.push({ ...stored, probe: candidate.probe, episodeIds: mapping.episodeIds });
    }
    await tvSourceFiles(source, services.client, settings.tv.managedRoot);
    ctx.repo.releaseHealth.assertEligible(source.offerKey, ref.nativeId);
    if (inspection.state) checkBinding(inspection.state);
    const facts = {
      identityVerified: true, plan, provider: releaseEvidence.provider, releaseTitle: releaseEvidence.title, selectedOfferKey: releaseEvidence.key,
      ...(snapshot.sourceReuse ? { source, attemptKey: prefix } : {}),
    };
    const versionId = await durableStep(ctx, `${prefix}:version`, () => { active(); return repo.recordVersion(acquisition.id, facts, content); });
    if (!snapshot.sourceReuse) { active(); if (repo.recordVersion(acquisition.id, facts, content) !== versionId) throw new Error("Legacy TV version differs from fresh verification"); }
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
