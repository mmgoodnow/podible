import { addIntent, transferIntent } from "../movies/acquisition-state";
import { randomUUID } from "node:crypto";
import type { MovieRun, MovieProgress, TvRun } from "./video-attempt";
import type { TvAttachment, TvInspection, TvRegistration } from "../tv/inspection";
import { playableVideoMember } from "@podible/video/containers";
import { fingerprint } from "../media/ranking";
import { assertDownloadObservation } from "../media/download-lifecycle";
import { ChangedVideoSource } from "../media/download-members";
import { TorrentNotFoundError, type DownloadLocation, type TorrentRef, type TorrentSnapshot } from "../media/torrent-client";
import path from "node:path";
import { PromotionRejected } from "../media/publication";
import { completeTvSource, tvSourceFiles, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { planSeasonPackPrefill, seasonPackReuseRatio } from "../tv/season-pack-reuse";
import { tvMetainfoBlockers } from "../tv/metainfo";
import type { Attempt, movieSelection, tvSelection } from "./video-selection";
import type { downloadDescriptor } from "../media/release-retrieval";
import { prepareLocalReuse, registeredMember, type Watch, type WatchedMember } from "../media/download-observation";
import type { ReleaseOffer } from "../media/offers";
import { type Evidence, RejectedRelease, type Replacement } from "@podible/engine/acquisition";
import { attachDownload, restoreDownload } from "./attach-download";

type Registration = Parameters<typeof attachDownload>[1];
type Metadata = Extract<Registration,{metainfo:Uint8Array}>["metadata"];

type MovieChoices = ReturnType<typeof movieSelection>;
type Packs = ReturnType<typeof tvSelection>;
type MovieRegistration = ReturnType<typeof addIntent.parse>;
type MovieAttachment = ReturnType<typeof transferIntent.parse>;
type MovieRelease = Evidence<MovieChoices["review"]["assess"]>["release"] | (MovieRegistration & { prefix: string });
type PackRelease = Evidence<Packs["review"]["assess"]>["release"] | (TvRegistration & { kind: "new"; plan: Attempt });
type Bound = Awaited<ReturnType<typeof restoreDownload>> & { metadata: Metadata };
export type MovieDownload = Bound & Pick<MovieRelease, "attempt" | "prefix" | "selection"> & {
  offer: Pick<ReleaseOffer, "key" | "title">;
};
type PackOffer = Pick<ReleaseOffer, "key" | "title" | "provider">;
type PackDownload = Bound & { plan: Attempt; offer: PackOffer } & (
  {kind:"new"|"sibling";reason:string} | {kind:"reuse";reusable:TvSource;verified:TorrentSnapshot}
);
export type TvDownload = Omit<Attempt, "source"> & {
  source: TvSource;
  releaseEvidence: PackOffer;
  reusable: boolean;
  inspection?: TvInspection;
};

type Descriptor = Parameters<typeof downloadDescriptor>;
type Position = Pick<Attempt, "prefix" | "attempt">;
type Refusal = RejectedRelease | "done";
type Observation<S> = Watch<WatchedMember,S> | Refusal;

export function movieTransfer(run: MovieRun, progress:MovieProgress) {
  const {layout,register,registration,attachment} = videoTransfer(run);
  const {adding,resume} = progress;
  const pending = resume?.transfer ?? progress.attachment;
  if (resume && (!pending || fingerprint(pending) !== resume.binding)) throw Error("Movie inspection binding changed");
  const saved = pending && attachment(pending,link => ({
    ...link, attempt:pending.attempt, prefix:"movie:attempt:"+pending.attempt, selection:pending.selection, offer:pending.offer,
  }));
  return {
    layout,
    checkpoints: {
      registration: adding && registration(adding,(attempt:number) => ({...adding,prefix:"movie:attempt:"+attempt})),
      transfer: saved,
      inspection: resume && saved,
    },
    registration: (release:MovieRelease) => register(release,release,metadata => movieRegistration(run,release,metadata,progress)),
    observation: (source:MovieDownload, canReplace:Replacement) => videoWatch(run,source,source,{
      recover: run.initial.lossRecoveryKeys?.includes(source.offer.key),
      stallMs: run.services.timing?.stallMs, completed: () => [source],
      canReplace: () => canReplace(source.attempt,[{hash:source.ref.nativeId}]),
    }),
  };
}

function packOffer({offerKey:key,title,provider}:TvSource):PackOffer {
  return {key,title,provider};
}

export function tvTransfer(run: TvRun, packs: Packs, checkBinding: (state:TvInspection) => void) {
  const { repo, target, inspections, adding, pending, resumeInspection: prior } = run;
  const {layout,transfer,register,registration,attachment} = videoTransfer(run);
  return {
    layout,
    checkpoints: {
      registration: adding && registration(adding,(plan:Attempt) => ({...adding,kind:"new" as const,plan})),
      transfer: pending && attachment(pending,(link,plan:Attempt) => ({
        ...link, kind:"new" as const, plan, offer:packOffer(pending.source), reason:pending.reason,
      })),
      inspection: prior && {
        key: prior.source.offerKey, infoHash: prior.source.ref.nativeId,
        // A different retained pack can occupy the same position after a restart.
        position: prior.reusable ? {
          retained: (plan:Attempt) => plan.prefix === prior.prefix && plan.source?.ref.nativeId === prior.source.ref.nativeId &&
            plan.source.ref.clientId === prior.source.ref.clientId,
        } : prior.attempt,
        validate() {
          checkBinding(prior);
          if (prior.prefix !== `tv:${prior.reusable ? "reuse" : "attempt"}:${prior.attempt}`)
            throw Error("Invalid TV inspection position");
        },
        async read() {
          const {source,attempt,prefix,skipFileIndexes,reusable} = prior;
          if (!completeTvSource(source,await run.services.client.inspect(source.ref)))
            throw Error("TV source no longer belongs to this acquisition");
          run.active();
          return {attempt,prefix,skipFileIndexes,reusable,source,releaseEvidence:packOffer(source),inspection:prior};
        },
      },
    },
    async registration(release:PackRelease) {
      if (release.kind === "new") return register(release,release.plan,metadata => packRegistration(run, release, metadata));
      const {plan} = release;
      const source = release.kind === "reuse" ? release.reusable : release.source;
      const {ref,location,offerKey,manifest:metadata} = source;
      const offer = packOffer(source);
      const linked = () => repo.downloads(target.id).find(row => row.offer_key === offerKey &&
        row.client_id === ref.clientId && row.native_id === ref.nativeId);
      const downloadId = release.kind === "reuse" ? linked()?.id : release.downloadId;
      if (!downloadId) return new RejectedRelease("reuse",offerKey,ref.nativeId);
      const common = {...transfer,intent:{location},metadata,offerKey,attempt:plan.attempt};
      if (release.kind === "sibling") {
        const {reason,evidence,jobs} = release;
        return attachDownload<PackDownload>(run.ctx.repo.releaseHealth.isOfferBlocked,{
          ...common,join:{downloadId,ref},
          eligible:() => linked()?.id === downloadId && packs.livePacks().some(row =>
            row.id === downloadId && row.evidence === evidence && row.jobs.some(id => jobs.includes(id))),
        }, link => {
          inspections.bind({...checkpoint(run,plan.attempt),source,downloadId,reason,shared:true,coverageVerified:true});
          return {...release,...link,metadata,offer};
        });
      }
      let verified:TvSource | undefined;
      let receipt:TorrentSnapshot | undefined;
      return attachDownload<PackDownload>(run.ctx.repo.releaseHealth.isOfferBlocked,{
        ...common,eligible:() => linked()?.id === downloadId,
        join:{downloadId,ref,completed:{
          accepts:seen => completeTvSource(source,seen),
          async verifyFiles() {
            try {
              verified = (await tvSourceFiles(source,run.services.client,run.settings.managedRoot)).source;
              return true;
            } catch (error) {
              if (error instanceof ChangedVideoSource || error instanceof TorrentNotFoundError) return false;
              throw error;
            }
          },
          record:seen => { receipt = seen; repo.observeDownload(downloadId,seen); },
        }},
      }, link => {
        if (!receipt || !verified) throw Error("Missing verified pack members");
        return {...link,kind:"reuse",plan,offer,metadata,reusable:verified,verified:receipt};
      }, () => run.emit(plan.prefix+":unavailable","replacing","Previously verified pack is no longer safely reusable"));
    },
    observation: (source:PackDownload, canReplace:Replacement) => packWatch(run,packs,source,canReplace),
  };
}

function videoTransfer(run: MovieRun | TvRun) {
  const movie = "movie" in run;
  const {rootId,owner,rediscover} = movie ? {
    rootId: "movies", owner: "Podible Movies",
    rediscover: run.manual.manualOffer ? undefined : () => run.services.search(run.movie),
  } : {
    rootId: "tv", owner: "Podible TV",
    rediscover: () => run.services.search(run.entry, run.episodes),
  };
  const { ctx, settings, services, repo: records, acquisition, active, emit, roots: { contentRoot } } = run;
  const { client } = services;
  const acquisitionId = acquisition.id;
  const layout = { rootId, owner, contentRoot, downloadRoot: path.join(settings.managedRoot, "downloads") };
  const transfer = { records, client, layout, acquisitionId, assertActive: active,
    linked: () => records.downloads(run.target.id, acquisitionId) };
  const linked = movie ? transfer.linked : () => run.repo.acquisitionDownloads(acquisitionId);

  function validate(saved: MovieRegistration | MovieAttachment | TvRegistration | TvAttachment) {
    if ("clientId" in saved && saved.clientId !== services.client.id) throw Error("Registration client changed");
    if ("source" in saved && (saved.source.ref.clientId !== services.client.id ||
        saved.source.ref.nativeId !== saved.source.manifest.infoHash)) throw Error("TV transfer changed");
    if ("jobId" in saved && (!movie || saved.configuration !== run.configuration ||
        saved.jobId !== run.job.id || saved.acquisitionId !== acquisitionId ||
        saved.targetId !== run.target.id || saved.revision !== run.target.revision))
      throw Error(`Movie ${"cache" in saved ? "registration" : "transfer"} no longer matches its request`);
  }

  function registration<A,R>(saved: MovieRegistration | TvRegistration, release: (attempt:A) => R) {
    return {
      position:saved.attempt, key:saved.offer.key, infoHash:saved.cache.infoHash,
      read(attempt:A) {
        validate(saved);
        return release(attempt);
      },
    };
  }

  function attachment<Args extends unknown[],D>(saved: MovieAttachment | TvAttachment, resume: (link:Bound,...args:Args) => D) {
    const {attempt:position,downloadId,shared} = saved;
    const {location,manifest:metadata,offerKey:key} = "source" in saved ? saved.source :
      {location:saved.location,manifest:saved.metadata,offerKey:saved.offer.key};
    const {infoHash} = metadata;
    return {
      position,key,infoHash,
      async read(...args:Args) {
        validate(saved);
        const link = await restoreDownload({...transfer,client:services.client,downloadId,shared,location,infoHash,linked});
        return resume({...link,metadata},...args);
      },
    };
  }

  async function register<R extends Descriptor[2]>(release:R, {prefix,attempt}:Position,
    checkpoint:(metadata:Metadata)=>Checkpoint | Promise<Checkpoint | Refusal>) {
    const { key, provider, inboxId } = release.offer;
    // A pinned add must reach reconciliation even if the release was since blocked.
    if (!("cache" in release) && ctx.repo.releaseHealth.isOfferBlocked(release.offer))
      return new RejectedRelease("blocked", key, release.offer.infoHash ?? undefined);
    const { metainfo, metadata } = await services.descriptor(release,rediscover);
    active();
    const { infoHash } = metadata;
    if (!("cache" in release) && (run.history.excludes(key, infoHash) || ctx.repo.releaseHealth.isOfferBlocked({ key, infoHash }))) {
      emit(`${attempt}:nuked-metainfo`, "replacing", "Torrent was previously rejected; trying another release");
      return new RejectedRelease("blocked", key, infoHash);
    }
    const oversize = metadata.size > (settings.maximumReleaseBytes ?? Infinity);
    const reportOversize = () => emit(`${attempt}:oversize`, "replacing", "Release exceeds the configured size limit; trying another release");
    if (oversize && !("cache" in release)) {
      reportOversize();
      return new RejectedRelease("oversize", key, infoHash);
    }
    const policy = await checkpoint(metadata);
    if (policy === "done" || policy instanceof RejectedRelease) return policy;
    return attachDownload(ctx.repo.releaseHealth.isOfferBlocked, {
      ...transfer, attempt, offerKey: key, metainfo, metadata,
      // A stricter limit stops a new send, not settlement of an earlier one.
      oversize,
      pinned: "cache" in release ? release.location : undefined, requireReuse: policy.requireReuse,
      checkStorage: ctx.assertStorage,
      currentMetainfo: () => ctx.currentMetainfo(provider, metainfo),
      beforeAdd(location) {
        active();
        if ("cache" in release) return;
        const cache = ctx.registrationReference(release.offer, metainfo, infoHash);
        if (!cache) throw new Error("Cannot pin registration metadata");
        policy.pin(location, cache);
      },
    }, (binding,restored) => {
      if (!restored) {
        ctx.recordPick(inboxId);
        policy.bind(binding.ref, binding.location, binding.control.downloadId, binding.shared);
      }
      return {...release,...binding,metadata};
    }, failure => {
      if (failure.reason === "oversize") reportOversize();
      if (failure.reason === "reuse")
        emit(`${prefix}:prefill-unavailable`, "retained", "Could not safely prefill this season pack; existing episodes retained");
      if (failure.reason === "capacity" && failure.detail)
        emit(`${attempt}:disk-space`, "replacing", failure.detail);
    });
  }
  return { layout, transfer, register, registration, attachment };
}

async function videoWatch<S>(run:MovieRun | TvRun, source:Bound & {offer:Pick<ReleaseOffer,"key"|"title">},
  {prefix,attempt}:Position, options:Pick<Watch<WatchedMember,S>,"completed"|"stallMs"|"canReplace"|"canWait"|"isComplete"|"qualify"> & {
    prefill?:WatchedMember["prefill"]; recover?:boolean; finishPackWait?():void;
  }):Promise<Watch<WatchedMember,S>> {
  const {ctx,services:{client},emit} = run;
  const {control:claim,offer,shared,sourceRoot,metadata,ref,location} = source;
  const {recover,prefill,finishPackWait,...policy} = options;
  emit(`${attempt}:downloading`, "downloading", `Downloading ${offer.title}`);
  const {transferWait} = ctx;
  const assertActive = () => { ctx.assertOperationActive(); claim.assertActive(); };
  return {
    ...policy, assertActive, online:ctx.downloadNetworkAvailable,
    wait:transferWait.location(finishPackWait ? prefix+":shared-pack" : prefix,ref,location),
    parts:[registeredMember({
      key:offer.key,client,ref,location,assertActive,passive:shared,prefill,
      record(seen) {
        claim.records.observeDownload(claim.downloadId,seen);
        ctx.onAcquisitionChange?.();
      },
      control:{client,claim,repair:recover ? {
        sourceRoot,metadata,subscribe:() => transferWait.recovery(prefix,ref,location),
      } : undefined},
      storage:source.storage,
    })],
    settled(failure) {
      if (finishPackWait) return finishPackWait();
      if (failure) emit(`${attempt}:${failure.reason}`, "replacing", failure.reason === "missing-transfer"
        ? "Torrent no longer in the client; looking for a different release"
        : "Download stalled; retained its data and looking for a different release");
    },
  };
}

async function packWatch(run: TvRun, packs: Packs, source: PackDownload, canReplace: Replacement):
  Promise<Observation<TvDownload>> {
  const { ctx, services: { client }, pending, inspections, episodes, intake, repo, snapshot, active, acquisition } = run;
  const { plan } = source;
  const { attempt, prefix, skipFileIndexes } = plan;
  const {ref,location,offer} = source;
  const reject = (reason: "blocked" | "reuse" | "coverage") => new RejectedRelease(reason, offer.key, ref.nativeId);
  const health = ctx.repo.releaseHealth;
  active();
  if (health.isOfferBlocked({ key: offer.key, infoHash: ref.nativeId })) return reject("blocked");
  if (source.kind === "reuse") return videoWatch<TvDownload>(run,source,plan,{
    isComplete:row => completeTvSource(source.reusable,row) && row.registrationDigest === source.verified.registrationDigest,
    canWait:() => false,
    completed:() => [{...plan,source:source.reusable,releaseEvidence:offer,reusable:true}],
  });
  const prepare = async (pack: TvSource) => ({
    attempt, prefix, skipFileIndexes, releaseEvidence: offer, reusable: false,
    source: (await tvSourceFiles(pack, client, run.settings.managedRoot)).source,
  });
  const { control, metadata, reason } = source;
  const resume = run.promotion ? await promotionResume(run, source) : undefined;
  if (resume === "done" || resume instanceof RejectedRelease) return resume;
  const proof = () => tvSourceSchema.parse(packProof(offer, ref, location, metadata));
  if (!source.shared) return videoWatch(run,source,plan,{
    prefill:resume, recover:snapshot.lossRecoveryHashes?.includes(metadata.infoHash),
    stallMs:packs.stallDeadlineMs, canReplace:() => canReplace(plan.attempt,[{hash:ref.nativeId}]),
    completed:async () => [await prepare(proof())],
  });
  const pack = proof();
  const canWait = (seen: TorrentSnapshot) => seen.sizeBytes === metadata.size && packs.canWaitForPack(seen);
  let verified = source.kind === "sibling" || !!(pending?.coverageVerified &&
    pending.attempt === attempt && pending.downloadId === control.downloadId);
  const qualify = async ([seen]:readonly (TorrentSnapshot|null)[]) => {
    if (!seen) return reject("reuse");
    assertDownloadObservation(seen, ref, location);
    if (completeTvSource(pack, seen)) return;
    if (!canWait(seen) || (await packs.coverPack(pack)).length !== episodes.length) return reject("coverage");
    control.assertActive();
    inspections.bind({ ...checkpoint(run, attempt), downloadId: control.downloadId,
      source: pack, shared: true, reason, coverageVerified: true });
    verified = true;
  };
  const selection = { title: offer.title, reason };
  active();
  repo.decision(acquisition.id, { ...intake, selection, waitingForSources: true,
    waitingPack: { title: offer.title, episodeCount: episodes.length } });
  return videoWatch(run,source,plan,{
    stallMs:packs.stallDeadlineMs, isComplete:seen => completeTvSource(pack,seen), canWait:seen => verified && canWait(seen),
    qualify:verified ? undefined : qualify,
    completed:async () => [await prepare(pack)],
    finishPackWait() {
      active();
      repo.decision(acquisition.id, { ...intake, selection: { ...selection, provider: offer.provider }, attempt });
    },
  });
}

function checkpoint(run: TvRun, attempt: number) {
  return { v: 1, revision: run.target.revision, configuration: run.expected, attempt,
    episodeIds: run.snapshot.episodeIds, acquisitionId: run.acquisition.id } as const;
}

function packProof({ key: offerKey, title, provider }: PackOffer, ref: TorrentRef, location: DownloadLocation, manifest: Metadata) {
  return { ref, location, offerKey, title, provider, manifest };
}

type Checkpoint = {
  requireReuse?: Registration["requireReuse"];
  pin(location: DownloadLocation, cache: import("../db/registration-cache").RegistrationCacheRef): void;
  bind(ref: TorrentRef, location: DownloadLocation, id: number, shared: boolean): void;
};

function movieRegistration(run: MovieRun, { attempt, offer, selection }: MovieRelease, metadata: Metadata, progress:MovieProgress): Checkpoint {
  const { job, acquisition, target, configuration, services, repo, manual } = run;
  const base = { v: 1, jobId: job.id, acquisitionId: acquisition.id, targetId: target.id,
    revision: target.revision, configuration, attempt, offer, selection };
  return {
    pin(location, cache) {
      run.assertChoice();
      const adding = addIntent.parse({ ...base, clientId: services.client.id, location, cache });
      repo.decision(acquisition.id, { ...manual, attempt, selection });
      progress.beforeAdd(adding);
    },
    bind(_ref, location, downloadId, shared) {
      const transfer = transferIntent.parse({ ...base, downloadId, fileId: randomUUID(), shared, location, metadata });
      repo.decision(acquisition.id, { ...manual, attempt, selection, transfer:{downloadId} });
      progress.bind(transfer);
    },
  };
}

async function packRegistration(run: TvRun, release: Extract<PackRelease, { kind: "new" }>, metadata: Metadata): Promise<Checkpoint | RejectedRelease | "done"> {
  const { ctx, services, inspections, acquisition, repo, entry, promotion, roots, episodes, emit,
    promotionAllowed, promotionScope, promotionSelection, active, stopPromotion } = run;
  const { plan: { attempt }, offer, reason } = release;
  const base = { ...checkpoint(run, attempt), reason };
  const assertActive = () => {
    active();
    if (!promotionAllowed()) throw new PromotionRejected("TV season promotion was disabled during pack preparation");
  };
  const reject = (why: "unsupported" | "blocked" | "coverage") => new RejectedRelease(why, offer.key, metadata.infoHash);
  if (tvMetainfoBlockers(metadata).length) {
    emit(`${attempt}:unsupported-packaging`, "replacing", "Release has no directly playable video; archive extraction is unsupported, trying another release");
    return reject("unsupported");
  }
  if (promotion) {
    if (offer.infoHash && offer.infoHash.toLowerCase() !== metadata.infoHash) return reject("blocked");
    async function coversSeason() {
      const decider = services.decider(entry);
      const { files } = metadata;
      const count = files.filter(file => playableVideoMember(file.path)).length;
      if (!decider.matchPack || !count || count > episodes.length) return false;
      const ids = await decider.matchPack({ entry, episodes, title: offer.title, files });
      const matched = new Set(ids);
      return matched.size === episodes.length && ids.length === matched.size && episodes.every(ep => matched.has(ep.id));
    }
    if (!("cache" in release) && !await coversSeason()) return reject("coverage");
    if (!promotionScope()) return stopPromotion("TV season scope changed before download; existing episodes retained");
  }
  return {
    requireReuse: promotion ? {
      assertActive, eligible: () => Boolean(promotionScope()),
      mayRejoin: id => repo.acquisitionDownloads(acquisition.id).some(download => download.id === id),
      async plan() {
        const selection = promotionSelection();
        if (!selection) return null;
        const files = await planSeasonPackPrefill({ repo: {tv:repo, releaseHealth:{isContentFileBlocked:ctx.isContentFileBlocked}}, contentRoot: roots.contentRoot,
          selection, metadata, active: assertActive });
        return new Map(files);
      },
    } : undefined,
    pin(location, cache) {
      if (location.rootId !== "tv") throw new Error("Invalid TV registration root");
      inspections.beforeAdd({ ...base, configuration: run.registration, clientId: services.client.id,
        location: { ...location, rootId: "tv" }, offer, cache });
    },
    bind(ref, location, downloadId, shared) {
      const proof = tvSourceSchema.safeParse(packProof(offer, ref, location, metadata));
      if (proof.success) {
        repo.recordPackEvidence(downloadId, proof.data);
        inspections.bind({ ...base, downloadId, source: proof.data, shared });
      } else throw new Error("Invalid TV transfer evidence");
    },
  };
}

async function promotionResume(run: TvRun, source: PackDownload) {
  const { services, roots, promotionScope, promotionAllowed, stopPromotion, pending, inspections, emit } = run;
  const { control, sourceRoot, ref, metadata: { infoHash, size }, plan: { prefix } } = source;
  const {downloadId} = control;
  const saved = pending?.downloadId === downloadId ? pending : undefined;
  const proof = await prepareLocalReuse({
    client:services.client,claim:control,sourceRoot,contentRoot:roots.contentRoot,
    size,minimum:Math.ceil(size * seasonPackReuseRatio),priorBytes:saved?.localBytes,deadline:saved?.prefillDeadline,
    wait:run.ctx.transferWait.location(saved?.localBytes === undefined ? prefix+":prefill" : prefix,ref,source.location),
    eligible:() => Boolean(promotionScope()) && ref.nativeId === infoHash,allowed:promotionAllowed,
    save:state => inspections.prefill(downloadId,state),
  });
  if (!proof) return stopPromotion("TV season pack is no longer in scope or lacks a private download layout; existing episodes retained");
  if (!proof.verified) {
    emit(`${prefix}:prefill-rejected`, "retained", "Transmission could not verify at least half of this season pack locally; download not started");
    return new RejectedRelease("reuse", source.offer.key, ref.nativeId);
  }
  emit(`${prefix}:prefill-verified`, "downloading", `Verified ${proof.verified} of ${size} bytes locally before downloading missing pieces`);
  return proof;
}
