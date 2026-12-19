import type { acquisitionProgress } from "./transfer-wait";
import { addIntent, transferIntent, type MovieInspection } from "../movies/acquisition-state";
import { randomUUID } from "node:crypto";
import type { MovieRun } from "../movies/acquisition-input";
import type { TvRegistration } from "../tv/inspection";
import { playableVideoMember } from "@podible/video/containers";
import { pauseIfUnneeded, recheckDownload, resumeDownload } from "../media/transfer-controls";
import { assertDownloadObservation, matchesTorrent } from "../media/download-lifecycle";
import { ChangedVideoSource } from "../media/download-members";
import { TorrentNotFoundError, type DownloadLocation, type TorrentRef, type TorrentSnapshot } from "../media/torrent-client";
import path from "node:path";
import { PromotionRejected } from "../media/publication";
import { completeTvSource, tvSourceFiles, tvSourceSchema, type TvSource } from "../tv/source-reuse";
import { readCanonicalDownload } from "../media/canonical-download";
import { advanceDownloadProgress, retainsPrefill, verifyPrefill } from "@podible/engine/observation";
import { planSeasonPackPrefill, seasonPackReuseRatio } from "../tv/season-pack-reuse";
import { tvMetainfoBlockers } from "../tv/metainfo";
import type { TvRun } from "../tv/acquisition-input";
import type { Attempt, movieSelection, tvSelection } from "./video-selection";
import { downloadDescriptor } from "../media/release-retrieval";
import { assertVideoStorage } from "../media/video-storage";
import { recoverMissingTorrentSource } from "../media/recovery-source";
import { sealObservedDownload, type Watch, type WatchedMember } from "../media/download-observation";
import { assertWorkerActive } from "./context";
import { registrationReference, type ReleaseOffer } from "../media/offers";
import { type Evidence, RejectedRelease } from "@podible/engine/acquisition";
import { attachDownload, joinDownload, type restoreDownload } from "./attach-download";

type Registration = Parameters<typeof attachDownload>[1];
type Metadata = Registration["metadata"];

type MovieChoices = ReturnType<typeof movieSelection>;
type Packs = ReturnType<typeof tvSelection>;
export type MovieProgress = ReturnType<typeof acquisitionProgress<
  ReturnType<typeof addIntent.parse>, ReturnType<typeof transferIntent.parse>, MovieInspection>>;
type MovieRelease = Evidence<MovieChoices["select"]>["release"] | (ReturnType<typeof addIntent.parse> & { prefix: string });
type PackRelease = Evidence<Packs["select"]>["release"] | (TvRegistration & { kind: "new"; plan: Attempt });
type Bound = Awaited<ReturnType<typeof restoreDownload>> & { metadata: Metadata };
export type MovieDownload = Bound & Pick<MovieRelease, "attempt" | "prefix" | "selection"> & {
  offer: Pick<ReleaseOffer, "key" | "title">;
};
type PackOffer = Pick<ReleaseOffer, "key" | "title" | "provider">;
type PackDownload = Bound & { kind: "new" | "sibling"; plan: Attempt; offer: PackOffer; reason: string };
type Retained = Extract<PackRelease, { kind: "reuse" }>;
export type TvDownload = Omit<Attempt, "source"> & {
  source: TvSource;
  releaseEvidence: PackOffer;
  reusable: boolean;
};

type Descriptor = Parameters<typeof downloadDescriptor>;
type Position = Pick<Attempt, "prefix" | "attempt">;
type Refusal = RejectedRelease | "done";
type Intent<A> = { retained: A } | { join: Pick<Parameters<typeof joinDownload>[1],
  "ref" | "location" | "offerKey" | "downloadId" | "eligible" | "linked" | "checkpoint">;
  joined(link: NonNullable<Awaited<ReturnType<typeof joinDownload>>>): A;
} | {
  release: Descriptor[2]; plan: Position;
  checkpoint(metadata: Metadata): Checkpoint | Promise<Checkpoint | Refusal>;
  bound(binding: Bound): A;
};
type Observation<S> = Watch<WatchedMember,S> | Refusal | { ready:readonly S[] };

export function movieTransfer(run: MovieRun, canReplace: MovieChoices["canReplace"], progress:MovieProgress) {
  return videoTransfer<MovieRelease, MovieDownload, MovieDownload>(run, {
    media: "movie", settings: run.settings.movies, rootId: "movies", owner: "Podible Movies",
    rediscover: run.manual.manualOffer ? undefined : () => run.services.search(run.movie),
    intent: release => ({ release, plan: release, checkpoint: metadata => movieRegistration(run, release, metadata,progress),
      bound: binding => ({ ...release, ...binding }) }),
    observation: source => videoWatch(run,source,source,{
      recover: run.initial.lossRecoveryKeys?.includes(source.offer.key),
      stallMs: run.services.timing?.stallMs, completed: () => [source],
      canReplace: () => canReplace(source.attempt, source.ref.nativeId),
    }),
  });
}

export function tvTransfer(run: TvRun, packs: Packs) {
  const { repo, target, inspections } = run;
  return videoTransfer<PackRelease, PackDownload | Retained, TvDownload>(run, {
    media: "tv", settings: run.settings.tv, rootId: "tv", owner: "Podible TV",
    rediscover: () => run.services.search(run.entry, undefined, run.episodes),
    intent(release) {
      if (release.kind === "reuse") return { retained: release };
      if (release.kind === "new") return { release, plan: release.plan,
        checkpoint: metadata => packRegistration(run, release, metadata), bound: binding => ({ ...release, ...binding }) };
      const { source, plan, downloadId, reason, evidence, jobs } = release;
      const { ref, location, offerKey, title, provider, manifest: metadata } = source;
      return {
        join: { ref, location, offerKey, downloadId,
          eligible: () => packs.livePacks().some(row => row.id === downloadId && row.evidence === evidence &&
            row.jobs.some(id => jobs.includes(id))),
          linked: () => repo.downloads(target.id).filter(row => row.offer_key === offerKey),
          checkpoint: () => inspections.bind({ ...checkpoint(run, plan.attempt), source,
            downloadId, reason, shared: true, coverageVerified: true }),
        },
        joined: link => ({ ...release, ...link, metadata, offer: { key: offerKey, title, provider } }),
      };
    },
    observation: source => packWatch(run, packs, source),
  });
}

function videoTransfer<R, A, S>(run: MovieRun | TvRun, input: {
  settings: { managedRoot: string; maximumReleaseBytes?: number | null };
  rootId: string; owner: string; media: Descriptor[1]; rediscover?: Descriptor[4];
  intent(release: R): Intent<A>;
  observation(source: A): Promise<Observation<S>>;
}) {
  const { settings, rootId, owner, media, rediscover } = input;
  const { ctx, services, repo: records, acquisition, active, emit, roots: { contentRoot } } = run;
  const { client } = services;
  const acquisitionId = acquisition.id;
  const layout = { rootId, owner, contentRoot, downloadRoot: path.join(settings.managedRoot, "downloads") };
  const transfer = { records, client, layout, acquisitionId, assertActive: active };

  async function registration(choice: R) {
    const intent = input.intent(choice);
    if ("retained" in intent) return intent;
    if ("join" in intent) {
      const link = await joinDownload(ctx.repo, { ...transfer, ...intent.join });
      return link ? { retained:intent.joined(link) } : new RejectedRelease("reuse", intent.join.offerKey, intent.join.ref.nativeId);
    }
    const { release, plan: { prefix, attempt } } = intent;
    const { key, provider, inboxId } = release.offer;
    // A pinned add must reach reconciliation even if the release was since blocked.
    if (!("cache" in release) && ctx.repo.releaseHealth.isOfferBlocked(release.offer))
      return new RejectedRelease("blocked", key, release.offer.infoHash ?? undefined);
    const { metainfo, metadata } = await downloadDescriptor(ctx, media, release,
      current => services.fetchMetainfo(current), rediscover);
    active();
    const { infoHash } = metadata;
    if (!("cache" in release) && (run.history.excludes(key, infoHash) || ctx.repo.releaseHealth.isOfferBlocked({ key, infoHash }))) {
      emit(`${attempt}:nuked-metainfo`, "replacing", "Torrent was previously rejected; trying another release");
      return new RejectedRelease("blocked", key, infoHash);
    }
    if (metadata.size > (settings.maximumReleaseBytes ?? Infinity)) {
      emit(`${attempt}:oversize`, "replacing", "Release exceeds the configured size limit; trying another release");
      return new RejectedRelease("oversize", key, infoHash);
    }
    const policy = await intent.checkpoint(metadata);
    if (policy === "done" || policy instanceof RejectedRelease) return policy;
    return attachDownload(ctx, {
      ...transfer, attempt, offerKey: key, metainfo, metadata,
      pinned: "cache" in release ? release.location : undefined, requireReuse: policy.requireReuse,
      checkStorage: () => assertVideoStorage(ctx.repo, contentRoot),
      currentMetainfo: () => ctx.repo.trackerAnnounces.currentMetainfo(provider, metainfo),
      beforeAdd(location) {
        active();
        if ("cache" in release) {
          if (location.rootId !== release.location.rootId || location.relativePath !== release.location.relativePath)
            throw new Error("Registration moved before reconciliation");
          return;
        }
        const { pin } = policy;
        ctx.repo.transaction(() => {
          const cache = registrationReference(ctx.repo, release.offer, metainfo, infoHash);
          if (!cache) throw new Error("Cannot pin registration metadata");
          pin(location, cache);
        });
      },
      recordPick(ref, location, id) {
        ctx.repo.releaseInbox.recordPick(inboxId, media, run.target.id, acquisition.reason);
        policy.bind(ref, location, id, !records.canInterruptDownload(id, acquisitionId));
      },
    }, binding => intent.bound({...binding,metadata}), failure => {
      if (failure.reason === "reuse")
        emit(`${prefix}:prefill-unavailable`, "retained", "Could not safely prefill this season pack; existing episodes retained");
      if (failure.reason === "capacity" && failure.detail)
        emit(`${attempt}:disk-space`, "replacing", failure.detail);
    });
  }
  return { layout, registration, observation:input.observation };
}

async function videoWatch<S>(run:MovieRun | TvRun, source:Bound & {offer:Pick<ReleaseOffer,"key"|"title">},
  {prefix,attempt}:Position, options:Pick<Watch<WatchedMember,S>,"completed"|"stallMs"|"canReplace"|"canWait"|"isComplete"> & {
    guardedResume?:WatchedMember["guardedResume"]; recover?:boolean; finishPackWait?():void;
  }):Promise<Watch<WatchedMember,S>> {
  const {ctx,services:{client},emit,roots:{contentRoot}} = run;
  const {control:claim,offer,shared,sourceRoot,metadata,ref,location} = source;
  const {recover,guardedResume,finishPackWait,...policy} = options;
  if (recover && !shared) await recoverMissingTorrentSource({ctx,client,claim,sourceRoot,metadata,prefix});
  emit(`${attempt}:downloading`, "downloading", `Downloading ${offer.title}`);
  if (!ctx.transferWait) throw Error("Transfer observation requires a worker claim");
  const assertActive = () => {
    assertWorkerActive(ctx);
    claim.assertActive();
  };
  return {
    ...policy, assertActive, online:ctx.downloadNetworkAvailable,
    wait:ctx.transferWait.location(finishPackWait ? prefix+":shared-pack" : prefix,ref,location),
    parts:[{
      key:offer.key,client,ref,location,assertActive,passive:shared,guardedResume,
      record(seen) {
        assertActive();
        claim.records.observeDownload(claim.downloadId,seen);
        ctx.onAcquisitionChange?.();
      },
      pause:observed => pauseIfUnneeded(client,{...claim,observed}),
      seal:row => sealObservedDownload(contentRoot,sourceRoot,client,row,assertActive),
    }],
    readyForInspection:shared ? async () => {
      const plan = await readCanonicalDownload(contentRoot,sourceRoot);
      assertActive();
      if (!plan) return true;
      if (!plan.ready || plan.clientId !== ref.clientId || plan.infoHash !== ref.nativeId)
        throw new Error("Shared download reservation changed");
      return plan.sealed;
    } : undefined,
    settled(failure) {
      if (finishPackWait) return finishPackWait();
      if (failure) emit(`${attempt}:${failure.reason}`, "replacing", failure.reason === "missing-transfer"
        ? "Torrent no longer in the client; looking for a different release"
        : "Download stalled; retained its data and looking for a different release");
    },
  };
}

async function packWatch(run: TvRun, packs: Packs, source: PackDownload | Retained):
  Promise<Observation<TvDownload>> {
  const { ctx, services: { client }, pending, inspections, episodes, intake, repo, snapshot, active, acquisition } = run;
  const { plan } = source;
  const { attempt, prefix, skipFileIndexes } = plan;
  const { ref, location } = source.kind === "reuse" ? source.reusable : source;
  const offer = source.kind === "reuse" ? {
    key: source.reusable.offerKey, title: source.reusable.title, provider: source.reusable.provider,
  } : source.offer;
  const reject = (reason: "blocked" | "reuse" | "coverage") => new RejectedRelease(reason, offer.key, ref.nativeId);
  const health = ctx.repo.releaseHealth;
  active();
  if (health.isOfferBlocked({ key: offer.key, infoHash: ref.nativeId })) return reject("blocked");
  const inspect = async () => {
    const seen = await client.inspect(ref);
    active();
    if (!matchesTorrent(seen, ref, location)) throw new Error("TV torrent observation changed identity or layout");
    return seen;
  };
  const prepare = async (pack: Retained["reusable"]) => ({
    attempt, prefix, skipFileIndexes, releaseEvidence: offer, reusable: source.kind === "reuse",
    source: (await tvSourceFiles(pack, client, run.settings.tv.managedRoot)).source,
  });
  if (source.kind === "reuse") {
    const unavailable = (message: string) => {
      run.emit(`${prefix}:unavailable`, "replacing", message);
      return reject("reuse");
    };
    const seen = await inspect().catch(missingTorrent);
    active();
    if (!seen) return unavailable("Previously verified pack was removed");
    assertDownloadObservation(seen, ref, location);
    if (!completeTvSource(source.reusable, seen)) return unavailable("Previously verified pack is no longer complete");
    let ready;
    try {
      ready = await prepare(source.reusable);
    } catch (error) {
      if (!(error instanceof ChangedVideoSource || error instanceof TorrentNotFoundError)) throw error;
      active();
      return unavailable("Previously verified pack is no longer safely reusable; its files changed");
    }
    active();
    health.assertEligible(offer.key, ref.nativeId);
    repo.observeDownload(repo.bindDownload(acquisition.id, ref, location, offer.key), seen);
    return { ready:[ready] };
  }
  const { control, metadata, reason } = source;
  const resume = run.promotion ? await promotionResume(run, source, inspect) : undefined;
  if (resume === "done" || resume instanceof RejectedRelease) return resume;
  const proof = () => tvSourceSchema.parse(packProof(offer, ref, location, metadata));
  if (!source.shared) return videoWatch(run,source,plan,{
    guardedResume:resume, recover:snapshot.lossRecoveryHashes?.includes(metadata.infoHash),
    stallMs:packs.stallDeadlineMs, canReplace:() => packs.canReplace(plan,ref.nativeId),
    completed:async () => [await prepare(proof())],
  });
  const pack = proof();
  const canWait = (seen: TorrentSnapshot) => seen.sizeBytes === metadata.size && packs.canWaitForPack(seen);
  let verified = source.kind === "sibling" || !!(pending?.coverageVerified &&
    pending.attempt === attempt && pending.downloadId === control.downloadId);
  if (!verified) {
    const seen = await inspect().catch(missingTorrent);
    if (!seen) return reject("reuse");
    assertDownloadObservation(seen, ref, location);
    if (!completeTvSource(pack, seen)) {
      if (!canWait(seen)) return reject("coverage");
      const covered = await packs.coverPack(pack);
      if (covered.length !== episodes.length) return reject("coverage");
      active();
      inspections.bind({ ...checkpoint(run, attempt), downloadId: control.downloadId,
        source: pack, shared: true, reason, coverageVerified: true });
      verified = true;
    }
  }
  const selection = { title: offer.title, reason };
  active();
  repo.decision(acquisition.id, { ...intake, selection, waitingForSources: true,
    waitingPack: { title: offer.title, episodeCount: episodes.length } });
  return videoWatch(run,source,plan,{
    stallMs:packs.stallDeadlineMs, isComplete:seen => completeTvSource(pack,seen), canWait:seen => verified && canWait(seen),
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

function missingTorrent(error: unknown) {
  if (error instanceof TorrentNotFoundError) return null;
  throw error;
}

type Checkpoint = {
  requireReuse?: Registration["requireReuse"];
  pin(location: DownloadLocation, cache: NonNullable<ReturnType<typeof registrationReference>>): void;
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
        const files = await planSeasonPackPrefill({ repo: ctx.repo, contentRoot: roots.contentRoot,
          selection, metadata, active: assertActive });
        return new Map(files);
      },
    } : undefined,
    pin(location, cache) {
      if (location.rootId !== "tv") throw new Error("Invalid TV registration root");
      inspections.beforeAdd({ ...base, clientId: services.client.id, location: { ...location, rootId: "tv" }, offer, cache });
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

async function promotionResume(run: TvRun, source: PackDownload, inspect: () => Promise<TorrentSnapshot>) {
  const { services, roots, promotionScope, promotionAllowed, stopPromotion, pending, inspections, active, emit } = run;
  const { control, sourceRoot, ref, metadata: { infoHash, size }, plan: { prefix } } = source;
  const canonical = await readCanonicalDownload(roots.contentRoot, sourceRoot);
  if (!canonical?.ready || canonical.clientId !== ref.clientId || canonical.infoHash !== infoHash || !promotionScope())
    return stopPromotion("TV season pack is no longer in scope or lacks a private download layout; existing episodes retained");
  const { downloadId } = control;
  const priorBytes = pending?.downloadId === downloadId ? pending.localBytes : undefined;
  const wait = run.ctx.transferWait;
  if (!wait) throw Error("Prefill requires a transfer subscription");
  const observation = wait.location(priorBytes === undefined ? prefix + ":prefill" : prefix,ref,source.location);
  observation.subscribe();
  const verified = await verifyPrefill({
    size, minimum:Math.ceil(size * seasonPackReuseRatio), priorBytes, allowed:promotionAllowed, observe:inspect,
    deadline:pending?.downloadId === downloadId ? pending.prefillDeadline : undefined,
    pin(prefillDeadline) {
      inspections.prefill(downloadId,{prefillDeadline});
      observation.subscribe();
    },
    async verifyLocalPieces() {
      if (promotionScope()) await recheckDownload(services.client, control);
    },
    park(seen,delay) {
      return observation.park([{progress:advanceDownloadProgress(seen),offline:false}],delay);
    },
  });
  if (verified && priorBytes === undefined) inspections.prefill(downloadId,{localBytes:verified});
  if (!promotionScope()) return stopPromotion("TV season pack is no longer in scope; existing episodes retained");
  if (!verified) {
    emit(`${prefix}:prefill-rejected`, "retained", "Transmission could not verify at least half of this season pack locally; download not started");
    return new RejectedRelease("reuse", source.offer.key, ref.nativeId);
  }
  emit(`${prefix}:prefill-verified`, "downloading", `Verified ${verified} of ${size} bytes locally before downloading missing pieces`);
  return async () => {
    active();
    const seen = await inspect();
    if (!retainsPrefill(seen, size, verified) || !promotionScope())
      throw new PromotionRejected("TV season pack can no longer resume safely with local reuse");
    if (seen.state !== "downloading" && seen.state !== "seeding" && !seen.complete)
      return resumeDownload(services.client, control, seen);
  };
}
