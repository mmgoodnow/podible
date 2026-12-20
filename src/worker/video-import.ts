import { ChangedVideoSource } from "../media/download-members";
import path from "node:path";
import { playableVideoMember } from "@podible/video/containers";
import { VideoRejection } from "@podible/video/family";
import type { Assignments, FileRecord } from "@podible/engine/item";
import { exactCoverage } from "@podible/engine/activation";
import { factsFromVideoProbe, type VideoProbe } from "@podible/video/facts";
import type { Candidate, ImportEvidence } from "@podible/video/import";
import { movieImportPlan } from "@podible/movies/import";
import { validateTvImportPlan, type TvImportPlan } from "@podible/tv/import";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import type { TorrentRef } from "../media/torrent-client";
import { fingerprint } from "../media/ranking";
import { publicationIntent, type MovieInspection } from "../movies/acquisition-state";
import type { MovieRun } from "../movies/acquisition-input";
import type { TvRun } from "../tv/acquisition-input";
import type { TvInspection } from "../tv/inspection";
import { completeTvSource, tvSourceFiles } from "../tv/source-reuse";
import { assertDownloadBinding } from "./attach-download";
import type { MovieDownload, MovieProgress, TvDownload } from "./video-transfer";
import { assertVideoStorage } from "../media/video-storage";
import { inspectDownloadMembers, batchSize, memberBatch, inspectAndAdoptMembers } from "../media/download-members";

type Members = Parameters<typeof inspectDownloadMembers>[0];
type Stored = Awaited<ReturnType<typeof adoptVideoMembers>>[number];
type Source = Pick<MovieDownload, "attempt" | "prefix"> & {
  ref: TorrentRef; sourceRoot: string; managedRoot: string; offerKey: string;
  manifest: Members["manifest"]; files: Members["files"]; skip?: number[];
  check(): void;
  save(): void;
  afterBatch?(phase: "probes" | "adopt"): Promise<void>;
};

async function inspectVideo<P, M extends {facts:TvImportPlan['files'][number]['facts']}>(run: MovieRun | TvRun, source: Source, state: {
  probes: Record<string, VideoProbe | null>; plan?: P;
}, review: {
  decide(files: Candidate[], single: boolean): Promise<P>;
  validate(plan: P, files: Candidate[]): P;
  decision(plan: P): unknown;
  coverage(plan:P, files:FileRecord[], evidence:()=>ImportEvidence):Assignments | Promise<Assignments|"done">;
  mappings(plan:P):{index:number|null;items:string[];mapping:M}[];
  eventPrefix: string;
  recordRejection?(): void;
}) {
  const { ctx, active, policy, repo, acquisition } = run;
  const { attempt, manifest, ref, offerKey } = source;
  const { files, incompleteProbe } = await probeVideoMembers(run, source, state.probes);
  const count = manifest.filter(file => playableVideoMember(file.path)).length;
  const validate = (raw: P) => review.validate(raw, files);
  let plan: P;
  if (state.plan) plan = validate(state.plan);
  else {
    plan = validate(await review.decide(files, attempt === 0 && count === 1 && !incompleteProbe));
    ctx.repo.transaction(() => {
      active();
      source.check();
      repo.decision(acquisition.id, review.decision(plan));
      state.plan = plan;
      source.save();
    });
  }
  // Snapshot health after any asynchronous source checks, before entering pure family code.
  const inventory = files.map(file=>({id:String(file.index),path:file.name,sizeBytes:file.sizeBytes}));
  try {
    const assigned = await review.coverage(plan,inventory,()=>({
      files,count,policy,complete:!!files.length && !incompleteProbe && !source.skip?.length,
      blocked:ctx.repo.releaseHealth.isOfferBlocked({key:offerKey,infoHash:ref.nativeId}),
    }));
    if (assigned==="done") return assigned;
    // Only policy-assigned files may reach adoption. A combined file cannot
    // shed one of its episodes, even when the rest of a pack is eligible.
    const byFile = new Map<string,string[]>();
    for (const {itemId,fileIds} of assigned) {
      if (fileIds.length!==1) throw Error("Expected one file per video item");
      const id = fileIds[0]!;
      byFile.set(id,[...byFile.get(id) ?? [],itemId]);
    }
    const eligible = review.mappings(plan).flatMap(({index,items,mapping})=>{
      const ids = byFile.get(String(index));
      if (!ids) return [];
      const file = files.find(f=>f.index===index);
      if (!file || !exactCoverage(items,ids)) throw Error("Video assignment changed mapping");
      byFile.delete(String(index));
      return [{file,mapping,facts:factsFromVideoProbe(file.probe,mapping.facts)}];
    });
    if (!eligible.length || byFile.size) throw Error("Incomplete video assignment");
    return {source,eligible,plan};
  } catch (error) {
    if (!(error instanceof VideoRejection)) throw error;
    const result = error.decision;
    active();
    if (result.recordRejection) review.recordRejection?.();
    run.emit(`${review.eventPrefix}:${result.event}`,result.stage,result.message);
    return new RejectedRelease(result.rejection,offerKey,ref.nativeId);
  }
}


async function claimVideo<M, F, C, V>(run: MovieRun | TvRun, inspection: { source: Source; eligible: {file:Candidate;mapping:M}[] }, version: {
  publication: V;
  repo: { recordVersion(id: number, facts: F, files: C[]): number };
  facts: F; fileIds: Record<string,string>; batched?: boolean;
  content(file: Stored, mapping: M): C;
  before?(): void;
  recorded?(id: number, files: Stored[]): void;
}) {
  const { ctx, active, acquisition } = run;
  const { source, eligible } = inspection;
  const { ref, offerKey } = source;
  function validate() {
    active();
    source.check();
    ctx.repo.releaseHealth.assertEligible(offerKey, ref.nativeId);
  }
  validate();
  const stored = await adoptVideoMembers(run, source, eligible.map(item => item.file), version.fileIds, version.batched);
  validate();
  const versionId = ctx.repo.transaction(() => {
    validate();
    version.before?.();
    const content = stored.map((file, i) => version.content(file, eligible[i]!.mapping));
    const id = version.repo.recordVersion(acquisition.id, version.facts, content);
    version.recorded?.(id, stored);
    return id;
  });
  return { ...version.publication, ref, versionId };
}

export function movieImport(run: MovieRun, inspections: MovieProgress) {
  const { ctx, services, job, acquisition, repo, target, configuration, manual, emit, movie, policy } = run;
  const managedRoot = run.settings.movies.managedRoot;
  const binding = () => inspections.resume?.transfer ?? inspections.attachment;
  async function inspect({ attempt, prefix, offer, metadata, ref, control, sourceRoot, selection }: MovieDownload) {
    emit(`${attempt}:verify`, "verifying", "Probing completed media and checking the selected movie");
    const receipt = binding(), prior = inspections.resume;
    if (!receipt || receipt.downloadId !== control.downloadId || receipt.metadata.infoHash !== ref.nativeId ||
        receipt.offer.key !== offer.key || receipt.metadata.files.length !== metadata.files.length ||
        receipt.metadata.files.some((file,i) => file.path !== metadata.files[i]?.path || file.size !== metadata.files[i]?.size) ||
        (prior && prior.binding !== fingerprint(receipt))) throw new Error("Movie inspection binding changed");
    if (prior && prior.identities.length !== metadata.files.length) throw new Error("Movie inspection inventory changed");
    const files = await services.client.files(ref);
    const manifest = metadata.files.map((file,i) => ({ ...file, identity: prior?.identities[i] }));
    const identities = await inspectDownloadMembers({ managedRoot, sourceRoot, files, manifest });
    const state: MovieInspection = prior ?? { v:1, transfer:receipt, binding:fingerprint(receipt), identities, probes:{} };
    manifest.forEach((file,i) => { file.identity = state.identities[i]; });
    const result = await inspectVideo(run, {
      attempt, prefix, offerKey: offer.key, ref, managedRoot, sourceRoot, manifest, files,
      check() { if (fingerprint(binding()) !== state.binding) throw new Error("Movie inspection binding changed"); },
      save: () => inspections.save(state),
    }, state, {
      decide: (files, single) => services.decider.inspect({ movie, policy, offer, files, selection,
        allowDecisions: single && !run.current && !manual.manualOffer && !run.replacingNukedCurrent() }),
      decision: importDecision => ({ ...manual, selection, transfer:receipt, importDecision, attempt }),
      validate: plan => movieImportPlan.parse(plan),
      eventPrefix: String(attempt),
      coverage:(plan,files,evidence)=>run.subject.coverage(files,{
        plan,inspection:evidence(),current:run.current,confirmedDefect:run.replacingNukedCurrent(),
      }),
      mappings:plan=>[{index:plan.fileIndex,items:run.subject.items,mapping:plan}],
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
        inspections.clear("acquire");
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
    const { attempt, prefix, source, reusable, skipFileIndexes, releaseEvidence: offer } = download;
    active();
    ctx.repo.crossSeed.saveTvProof(acquisition.id, job.id, prefix, source);
    const { ref, offerKey } = source;
    if (ctx.repo.releaseHealth.isOfferBlocked({ key: offerKey, infoHash: ref.nativeId }))
      return new RejectedRelease("blocked", offerKey, ref.nativeId);
    let members;
    try {
      members = await tvSourceFiles(source, services.client, managedRoot);
    } catch (error) {
      if (!reusable || !(error instanceof ChangedVideoSource)) throw error;
      emit(`${prefix}:unavailable`, "replacing", "Previously verified pack is no longer safely reusable; its files changed");
      return new RejectedRelease("reuse", offerKey, ref.nativeId);
    }
    const { sourceRoot, files } = members;
    const state: TvInspection = prior ?? {
      acquisitionId: acquisition.id, downloadId: repo.torrent(ref.clientId, ref.nativeId)?.id ?? 0,
      v:1, revision:run.target.revision, configuration:run.expected, source, episodeIds:snapshot.episodeIds,
      attempt, prefix, reusable, skipFileIndexes, probes:{}, fileIds:{},
    };
    const check = () => checkBinding(state);
    check();
    if (!prior) inspections.save(state);
    emit(`${attempt}:verifying`, "verifying", "Checking playable streams and exact episode coverage");
    const result = await inspectVideo<TvImportPlan, TvImportPlan["files"][number]>(run, {
      attempt, prefix, ref, offerKey, managedRoot, sourceRoot, files, manifest:source.manifest.files,
      skip:skipFileIndexes, check, save: () => inspections.save(state), afterBatch: inspections.afterBatch,
    }, state, {
      decide: (files, single) => services.decider(entry).inspect({ entry, episodes, policy, offer, files,
        allowDecisions: single && !promotion && !reusable }),
      validate: (plan, files) => validateTvImportPlan(plan, files, episodes, entry),
      decision: plan => ({ ...run.intake, releaseTitle:offer.title, provider:offer.provider, plan, attempt }),
      eventPrefix: prefix,
      mappings:plan=>plan.files.map(mapping=>({index:mapping.fileIndex,items:mapping.episodeIds.map(id=>"tv:"+run.target.id+":"+id),mapping})),
      async coverage(plan,files,evidence) {
        if (!promotion) return run.subject.coverage(files,{plan,inspection:evidence(),reusable,promotion:undefined});
        const selection = run.promotionSelection();
        if (!selection) return run.stopPromotion("TV season scope changed during import; existing episodes retained");
        const observation = await services.client.inspect(ref);
        return run.subject.coverage(files,{plan,inspection:evidence(),reusable,promotion:{
          selection,intact:!observation.integrityError && completeTvSource(source,observation),
        }});
      },
      recordRejection() {
        const torrent = repo.torrent(ref.clientId, ref.nativeId);
        if (torrent) repo.recordEpisodeRejection(acquisition.id, prefix, torrent.id, offer.key, snapshot.episodeIds);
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

async function probeVideoMembers({ active, services }: MovieRun | TvRun, input: Source, probes: Record<string, VideoProbe | null>) {
  const { manifest } = input;
  const candidates = input.files.filter(file => !input.skip?.includes(file.index) && playableVideoMember(path.extname(file.path)));
  const files: Candidate[] = [];
  async function probeCandidate(file: Members["files"][number]) {
    active();
    let probe = probes[file.index];
    if (!Object.hasOwn(probes, file.index)) {
      try { probe = await services.probe(file.path); } catch { probe = null; }
    }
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
  const { contentRoot } = roots;
  const stored = await inspectAndAdoptMembers({
    ...input, active, contentRoot, downloads: path.resolve(input.managedRoot, "downloads"),
    files: () => services.client.files(input.ref),
    assertStorage: () => assertVideoStorage(ctx.repo, contentRoot),
  }, selected, fileIds, batch);
  return stored.map((file, i) => ({ ...file, probe: selected[i]!.probe }));
}
