import path from "node:path";
import { lstat } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { playableVideoMember } from "@podible/video/containers";
import { factsFromVideoProbe, type VideoProbe } from "@podible/video/probe";
import { evaluateVideoQuality, type VideoFacts } from "@podible/video/quality";
import { acceptCandidate, fileClaims } from "@podible/engine/rules";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import type { TorrentRef } from "../media/torrent-client";
import { fingerprint } from "../media/ranking";
import { publicationIntent, readMovieIntake, type MovieInspection } from "../movies/acquisition-state";
import type { MovieRun } from "../movies/acquisition-input";
import type { TvRun } from "../tv/acquisition-input";
import type { TvInspection } from "../tv/inspection";
import { validateTvImportPlan, type TvImportPlan } from "../tv/agents";
import { completeTvSource, tvSourceFiles } from "../tv/source-reuse";
import { eligibleTvSeasonPlan } from "../tv/season-promotion";
import { assertDownloadBinding } from "./attach-download";
import type { InspectionProgress } from "./transfer-wait";
import type { MovieDownload, TvDownload } from "./video-transfer";
import { finalizeCanonicalDownloadFile, readCanonicalDownload, resolveDownloadFile } from "../media/canonical-download";
import { adoptContentFile } from "../media/content-store";
import { assertVideoStorage } from "../media/video-storage";
import { inspectDownloadMembers } from "../media/download-members";
import { durableStep } from "./context";

type Members = Parameters<typeof inspectDownloadMembers>[0];
type Candidate = { index: number; name: string; sizeBytes: number; probe: VideoProbe };
type Mapping = TvImportPlan["files"][number] | NonNullable<MovieInspection["plan"]>;
type Accepted<M> = { file: Candidate; facts: VideoFacts; mapping: M };
type Stored = Awaited<ReturnType<typeof adoptVideoMembers>>[number];
type Source = Pick<MovieDownload, "attempt" | "prefix"> & {
  ref: TorrentRef; sourceRoot: string; managedRoot: string; offerKey: string;
  manifest: Members["manifest"]; files: Members["files"]; skip?: number[];
  check(): void;
  save(): void;
  afterBatch?(phase: "probes" | "adopt"): Promise<void>;
};

async function inspectVideo<P, M extends Mapping>(run: MovieRun | TvRun, source: Source, state: {
  probes: Record<string, VideoProbe | null>; plan?: P;
}, review: {
  decide(files: Candidate[], single: boolean): Promise<P>;
  validate?(plan: P, files: Candidate[]): P;
  decision(plan: P): unknown;
  coverage?(plan: P, files: Candidate[], count: number): Promise<RejectedRelease | "done" | undefined>;
  mappings(plan: P, files: Candidate[]): M[];
  improves?(facts: VideoFacts): boolean;
  reject(plan: P, complete: boolean, assessment?: ReturnType<typeof evaluateVideoQuality>): RejectedRelease;
}) {
  const { ctx, active, policy, repo, acquisition } = run;
  const { prefix, attempt, manifest, ref, offerKey } = source;
  const { files, incompleteProbe } = await probeVideoMembers(run, source, state.probes);
  const count = manifest.filter(file => playableVideoMember(file.path)).length;
  const validate = (raw: P) => review.validate ? review.validate(raw, files) : raw;
  const plan = state.plan ? validate(state.plan) : await durableStep(ctx, `${prefix}:inspect`, async () => {
    const result = validate(await review.decide(files, attempt === 0 && count === 1 && !incompleteProbe));
    ctx.repo.transaction(() => {
      active();
      source.check();
      repo.decision(acquisition.id, review.decision(result));
      state.plan = result;
      source.save();
    });
    return result;
  });
  const stop = await review.coverage?.(plan, files, count);
  if (stop) return stop;
  const eligible: Accepted<M>[] = [];
  const blocked = ctx.repo.releaseHealth.isOfferBlocked({ key: offerKey, infoHash: ref.nativeId });
  let assessment;
  for (const mapping of review.mappings(plan, files)) {
    const file = files.find(candidate => candidate.index === mapping.fileIndex);
    if (!file) continue;
    const facts = factsFromVideoProbe(file.probe, mapping.facts);
    assessment = evaluateVideoQuality(policy, facts);
    if (acceptCandidate("imported", {
      eligibility: assessment.eligibility, improvesOrRepairs: () => review.improves?.(facts) ?? true,
      blocked,
    })) eligible.push({ file, facts, mapping });
  }
  if (!eligible.length) return review.reject(plan, !!files.length && !incompleteProbe && !source.skip?.length, assessment);
  return { source, eligible, plan };
}

async function claimVideo<M, F, C, V>(run: MovieRun | TvRun, inspection: { source: Source; eligible: Accepted<M>[] }, version: {
  publication: V;
  repo: { recordVersion(id: number, facts: F, files: C[]): number };
  facts: F; fileIds: Record<string,string>; batched?: boolean;
  content(file: Stored, mapping: M): C;
  before?(): void;
  recorded?(id: number, files: Stored[]): void;
}) {
  const { ctx, active, acquisition } = run;
  const { source, eligible } = inspection;
  const { prefix, ref, offerKey } = source;
  function validate() {
    active();
    source.check();
    ctx.repo.releaseHealth.assertEligible(offerKey, ref.nativeId);
  }
  validate();
  const stored = await adoptVideoMembers(run, source, eligible.map(item => item.file), version.fileIds, version.batched);
  validate();
  const versionId = await durableStep(ctx, `${prefix}:version`, () => ctx.repo.transaction(() => {
    validate();
    version.before?.();
    const content = stored.map((file, i) => version.content(file, eligible[i]!.mapping));
    const id = version.repo.recordVersion(acquisition.id, version.facts, content);
    version.recorded?.(id, stored);
    return id;
  }));
  return { ...version.publication, ref, versionId };
}

export function movieImport(run: MovieRun, inspections?: InspectionProgress<MovieInspection>) {
  const { ctx, services, job, acquisition, repo, target, configuration, manual, emit, movie, policy } = run;
  const managedRoot = run.settings.movies.managedRoot;
  const binding = () => readMovieIntake(repo.acquisition(acquisition.id)!.decision_json)?.transfer ?? null;
  async function inspect({ attempt, prefix, offer, metadata, ref, control, sourceRoot, selection }: MovieDownload) {
    emit(`${attempt}:verify`, "verifying", "Probing completed media and checking the selected movie");
    const receipt = binding(), prior = inspections?.resume;
    if (!receipt || receipt.downloadId !== control.downloadId || receipt.metadata.infoHash !== ref.nativeId ||
        receipt.offer.key !== offer.key || receipt.metadata.files.length !== metadata.files.length ||
        receipt.metadata.files.some((file,i) => file.path !== metadata.files[i]?.path || file.size !== metadata.files[i]?.size) ||
        (prior && prior.binding !== fingerprint(receipt))) throw new Error("Movie inspection binding changed");
    if (prior && prior.identities.length !== metadata.files.length) throw new Error("Movie inspection inventory changed");
    const files = await services.client.files(ref);
    const manifest = metadata.files.map((file,i) => ({ ...file, identity: prior?.identities[i] }));
    const identities = await inspectDownloadMembers({ managedRoot, sourceRoot, files, manifest });
    const state: MovieInspection = prior ?? { v:1, binding:fingerprint(receipt), identities, probes:{} };
    manifest.forEach((file,i) => { file.identity = state.identities[i]; });
    const result = await inspectVideo(run, {
      attempt, prefix, offerKey: offer.key, ref, managedRoot, sourceRoot, manifest, files,
      check() { if (fingerprint(binding()) !== state.binding) throw new Error("Movie inspection binding changed"); },
      save: () => inspections?.save(state),
    }, state, {
      decide: (files, single) => services.decider.inspect({ movie, policy, offer, files, selection,
        allowDecisions: single && !run.current && !manual.manualOffer && !run.replacingNukedCurrent() }),
      decision: importDecision => ({ ...manual, selection, transfer:receipt, importDecision, attempt }),
      mappings(plan, files) {
        if (plan.fileIndex === null || !files.some(file => file.index === plan.fileIndex)) return [];
        const item = { media: "movie", id: target.id };
        fileClaims([item], files, file => file.index)(plan.fileIndex, [item]);
        return [plan];
      },
      improves: run.improvesOrRepairs,
      reject(plan, _, quality) {
        if (!quality) emit(`${attempt}:invalid-content`, "replacing", plan.reason || "No verified main movie in this release");
        else emit(`${attempt}:invalid-quality`, "retained", quality.reasons.join("; ") ||
          "Probed release is not an improvement; kept the current movie");
        return new RejectedRelease(quality?.eligibility === "eligible" ? "not-improved" : "invalid-files", offer.key, ref.nativeId);
      },
    });
    return typeof result === "string" || result instanceof RejectedRelease ? result : { ...result, receipt };
  }
  function claim(inspection: Evidence<typeof inspect>) {
    const { receipt: { downloadId, fileId }, source: { attempt, offerKey } } = inspection;
    const chosen = inspection.eligible[0]!;
    return claimVideo(run, inspection, {
      repo, publication: { attempt, offerKey }, facts: chosen.facts, fileIds: { [chosen.file.index]: fileId }, content: file => file,
      before: run.assertChoice,
      recorded(versionId, [content]) {
        if (!content || !repo.version(versionId)?.files.some(file => file.id === content.id))
          throw new Error("Movie version belongs to another import attempt; source identity was not changed");
        const publication = publicationIntent.parse({ v:1, jobId:job.id, acquisitionId:acquisition.id,
          targetId:target.id, versionId, downloadId, offerKey, configuration, attempt, revision:target.revision });
        const decision = repo.acquisition(acquisition.id)!.decision_json;
        repo.decision(acquisition.id, { ...JSON.parse(decision ?? "{}"), transfer:undefined, publication });
        ctx.repo.releaseHealth.bindMovieVersionSource(versionId, downloadId, offerKey);
        inspections?.clear("acquire");
      },
    });
  }
  return { inspect, claim };
}

export function tvImport(run: TvRun) {
  const { ctx, job, acquisition, repo, services, inspections, snapshot, emit, active, episodes, entry, policy, promotion } = run;
  const managedRoot = run.settings.tv.managedRoot;
  function checkBinding(state: TvInspection) {
    active();
    if (state.source.ref.clientId !== services.client.id) throw new Error("TV client changed");
    assertDownloadBinding({ records: repo, client: services.client, owner: "Podible TV",
      downloadId: state.downloadId, location: state.source.location, infoHash: state.source.ref.nativeId,
      linked: () => repo.acquisitionDownloads(state.acquisitionId) });
  }
  async function inspect(download: TvDownload, prior?: TvInspection) {
    const { attempt, prefix, prepared, reusable, skipFileIndexes, releaseEvidence: offer } = download;
    const source = await durableStep(ctx, `${prefix}:source-evidence`, () => {
      active();
      ctx.repo.crossSeed.saveTvProof(acquisition.id, job.id, prefix, prepared.source);
      return prepared.source;
    });
    const { ref, offerKey } = source;
    if (ctx.repo.releaseHealth.isOfferBlocked({ key: offerKey, infoHash: ref.nativeId }))
      return new RejectedRelease("blocked", offerKey, ref.nativeId);
    const { sourceRoot, files } = await tvSourceFiles(source, services.client, managedRoot);
    const state: TvInspection = prior ?? {
      acquisitionId: acquisition.id, downloadId: repo.torrent(ref.clientId, ref.nativeId)?.id ?? 0,
      v:1, revision:run.target.revision, configuration:run.expected, source, episodeIds:snapshot.episodeIds,
      attempt, prefix, reusable, skipFileIndexes, probes:{}, fileIds:{},
    };
    const check = () => { if (inspections) checkBinding(state); };
    check();
    if (!prior) inspections?.save(state);
    emit(`${attempt}:verifying`, "verifying", "Checking playable streams and exact episode coverage");
    const result = await inspectVideo<TvImportPlan, TvImportPlan["files"][number]>(run, {
      attempt, prefix, ref, offerKey, managedRoot, sourceRoot, files, manifest:source.manifest.files,
      skip:skipFileIndexes, check, save: () => inspections?.save(state), afterBatch: inspections?.afterBatch,
    }, state, {
      decide: (files, single) => services.decider(entry).inspect({ entry, episodes, policy, offer, files,
        allowDecisions: single && !promotion && !reusable }),
      validate: (plan, files) => validateTvImportPlan(plan, files, episodes, entry),
      decision: plan => ({ ...run.intake, releaseTitle:offer.title, provider:offer.provider, plan, attempt }),
      async coverage(plan, files, count) {
        if (!promotion) return;
        const selection = run.promotionSelection();
        if (!selection) return run.stopPromotion("TV season scope changed during import; existing episodes retained");
        const observation = await services.client.inspect(ref);
        if (observation.integrityError || !completeTvSource(source, observation) || !eligibleTvSeasonPlan(selection, plan, files, count)) {
          emit(`${prefix}:promotion-ineligible`, "retained", "Pack is incomplete or would regress selected episode quality; existing episodes retained");
          return new RejectedRelease("coverage", offer.key, ref.nativeId);
        }
      },
      mappings: plan => plan.files,
      reject(plan, complete) {
        active();
        const torrent = repo.torrent(ref.clientId, ref.nativeId);
        if (torrent && complete) repo.recordEpisodeRejection(acquisition.id, prefix, torrent.id, offer.key, snapshot.episodeIds);
        emit(`${prefix}:invalid`, "replacing", plan.reason);
        return new RejectedRelease(reusable ? "reuse" : "invalid-files", offer.key, ref.nativeId);
      },
    });
    return typeof result === "string" || result instanceof RejectedRelease ? result : { ...result, state, offer };
  }
  function claim(inspection: Evidence<typeof inspect>) {
    const { plan, state, offer } = inspection;
    return claimVideo(run, inspection, {
      repo, publication: { prefix:state.prefix }, batched:snapshot.batchAdoption, fileIds:state.fileIds,
      facts: { identityVerified:true, plan, provider:offer.provider, releaseTitle:offer.title,
        selectedOfferKey:offer.key, source:state.source, attemptKey:state.prefix },
      content: (file, mapping) => ({ ...file, episodeIds:mapping.episodeIds }),
    });
  }
  return { inspect, claim, checkBinding };
}

// Offsets are part of the durable adoption keys.
const batchSize = 4;
// Keep input order and never release the writer while a sibling is in flight.
async function memberBatch<T, R>(members: T[], offset: number, process: (member: T) => Promise<R>) {
  const settled = await Promise.allSettled(members.slice(offset, offset + batchSize).map(process));
  return settled.map(result => { if (result.status === "rejected") throw result.reason; return result.value; });
}

async function probeVideoMembers({ ctx, active, services }: MovieRun | TvRun, input: Source, probes: Record<string, VideoProbe | null>) {
  const { prefix, manifest } = input;
  const candidates = input.files.filter(file => !input.skip?.includes(file.index) && playableVideoMember(path.extname(file.path)));
  const files: Candidate[] = [];
  async function probeCandidate(file: Members["files"][number]) {
    active();
    const probe = await durableStep(ctx, `${prefix}:probe:${file.index}`, async () => {
      if (Object.hasOwn(probes, file.index)) return probes[file.index];
      try { return await services.probe(file.path); } catch { return null; }
    });
    probes[file.index] = probe ?? null;
    const expected = manifest[file.index]!;
    return probe ? { index: file.index, name: expected.path, sizeBytes: expected.size, probe } : null;
  }
  for (let i = 0; i < candidates.length; i += batchSize) {
    for (const file of await memberBatch(candidates, i, probeCandidate)) if (file) files.push(file);
    active();
    input.save();
    await input.afterBatch?.("probes");
  }
  return { files, incompleteProbe: files.length !== candidates.length };
}

async function adoptVideoMembers({ ctx, active, roots, services }: MovieRun | TvRun, input: Source,
  selected: Candidate[], fileIds: Record<string,string>, batch?: boolean) {
  const { prefix, manifest, managedRoot, sourceRoot } = input;
  const { contentRoot } = roots;
  if (!selected.length || new Set(selected.map(file => file.index)).size !== selected.length ||
      selected.some(file => !manifest[file.index]?.identity || manifest[file.index]?.size !== file.sizeBytes ||
        manifest[file.index]?.path !== file.name))
    throw new Error("Invalid inspected video selection");
  const verify = async () => {
    active();
    const files = await services.client.files(input.ref);
    await inspectDownloadMembers({managedRoot,sourceRoot,files,manifest});
    active();
    return files;
  };
  const paths = new Map((await verify()).map(file => [file.index,file.path]));
  const verifiedPath = async (candidate: Candidate) => {
    const file = paths.get(candidate.index)!;
    const resolved = await resolveDownloadFile(contentRoot,sourceRoot,file,candidate.sizeBytes);
    const stat = await lstat(resolved.path), identity = manifest[candidate.index]!.identity!;
    if (stat.dev !== identity.device || stat.ino !== identity.inode || stat.size !== candidate.sizeBytes ||
        stat.mtimeMs !== identity.mtimeMs || stat.ctimeMs !== identity.ctimeMs)
      throw new Error("Selected video file changed after verification");
    return file;
  };
  const batched = batch && selected.length > 1 && await durableStep(ctx, `${prefix}:adoption-mode`, async () => {
    const reservation = await readCanonicalDownload(contentRoot,sourceRoot);
    if (!reservation?.sealed) return false;
    const objects = new Set(reservation.files.filter(file => file.relativePath).map(file => file.path));
    return selected.every(file => objects.has(manifest[file.index]!.path));
  });
  type Stored = Awaited<ReturnType<typeof adoptContentFile>>;
  const content: (Stored & {probe: VideoProbe})[] = [];
  if (batched) {
    for (let offset = 0; offset < selected.length; offset += batchSize) {
      const group = await durableStep(ctx, `${prefix}:adopt-group:${offset}`, async () => {
        active();
        await assertVideoStorage(ctx.repo, contentRoot);
        return memberBatch(selected, offset, async candidate => {
          active();
          const file = await verifiedPath(candidate);
          const stored = await finalizeCanonicalDownloadFile(contentRoot,sourceRoot,file,candidate.sizeBytes,active);
          if (!stored) throw new Error("Sealed canonical reservation disappeared");
          return { ...stored, probe: candidate.probe };
        });
      });
      content.push(...group);
      await input.afterBatch?.("adopt");
    }
  } else for (const candidate of selected) {
    const {index} = candidate;
    const fileId = fileIds[index] ?? await durableStep(ctx, `${prefix}:file-id:${index}`, randomUUID);
    if (!fileIds[index]) {
      fileIds[index] = fileId;
      input.save();
    }
    const stored = await durableStep(ctx, `${prefix}:adopt:${index}`, async () => {
      active();
      await assertVideoStorage(ctx.repo,contentRoot);
      return adoptContentFile({contentRoot,sourceRoot,sourcePath:await verifiedPath(candidate),
        fileId,expectedSize:candidate.sizeBytes,assertActive:active});
    });
    content.push({ ...stored, probe: candidate.probe });
  }
  await verify();
  return content;
}
