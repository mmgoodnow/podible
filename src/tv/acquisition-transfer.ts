import type { TvRegistration } from "./inspection";
import { playableVideoMember } from "@podible/video/containers";
import { recheckDownload, resumeDownload } from "../media/transfer-controls";
import { joinDownload, videoTransfer } from "../worker/attach-download";
import { assertDownloadObservation } from "../media/download-lifecycle";
import { ChangedVideoSource } from "../media/download-members";
import { TorrentNotFoundError } from "../media/torrent-client";
import { RejectedRelease, type Evidence } from "@podible/engine/acquisition";
import { matchesTorrent } from "../media/download-lifecycle";
import path from "node:path";
import { durableStep } from "../worker/context";
import { TvPromotionRejected } from "./publication";
import type { ReleaseOffer } from "../media/offers";
import { completeTvSource, tvSourceFiles, tvSourceSchema } from "./source-reuse";
import { readCanonicalDownload } from "../media/canonical-download";
import { verifySeasonPackPrefill, retainsSeasonPackPrefill, planSeasonPackPrefill } from "./season-pack-reuse";
import { tvMetainfoBlockers } from "./metainfo";

import type { TvRun } from "./acquisition-input";
import type { Attempt, search } from "./acquisition-search";

function missingTorrent(error: unknown) {
  if (error instanceof TorrentNotFoundError) return null;
  throw error;
}

export function transfer(run: TvRun, packs: ReturnType<typeof search>) {
  const { coverPack, canWaitForPack, stallDeadlineMs } = packs;
  const {
    ctx, services, inspections, acquisition, repo, target, entry, intake, promotion, settings,
    roots, expected, pending, active, emit, promotionAllowed, promotionScope, promotionSelection,
    stopPromotion, snapshot, episodes,
  } = run;
  const layout = { rootId: "tv", owner: "Podible TV", contentRoot: roots.contentRoot,
    downloadRoot: path.join(settings.tv.managedRoot, "downloads") };
  const { register, observe } = videoTransfer(run, "tv", layout, settings.tv.maximumReleaseBytes,
    () => services.search(entry, undefined, episodes));
  const checkpoint = { v: 1, revision: target.revision, configuration: expected,
    episodeIds: snapshot.episodeIds, acquisitionId: acquisition.id } as const;
  type Registering = TvRegistration & { kind: "new"; plan: Attempt };
  const attach = async (release: Evidence<ReturnType<typeof search>["select"]> | Registering) => {
    if (release.kind === "reuse") return release;
    if (release.kind === "sibling") {
      const {source,downloadId,plan,reason} = release;
      const {ref,location,offerKey,title,provider,manifest} = source;
      const link = await joinDownload(ctx.repo,{
        records:repo,client:services.client,layout,ref,location,offerKey,downloadId,
        acquisitionId:acquisition.id,assertActive:active,
        eligible:() => packs.livePacks().some(row => row.id === downloadId && row.evidence === release.evidence &&
          row.jobs.some(id => release.jobs.includes(id))),
        linked:() => repo.downloads(target.id).filter(row => row.offer_key === offerKey),
        checkpoint:() => inspections?.bind({...checkpoint,attempt:plan.attempt,source,
          downloadId,reason,shared:true,coverageVerified:true}),
      });
      if (!link) return new RejectedRelease("reuse", offerKey, ref.nativeId);
      return {...release,...link,metadata:manifest,offer:{key:offerKey,title,provider}};
    }
    const { plan: { prefix, attempt }, offer } = release;
    const assertPrefillActive = () => {
      active();
      if (!promotionAllowed()) throw new TvPromotionRejected("TV season promotion was disabled during pack preparation");
    };
    const registered = await register(release, release.plan, {
      async validate(metadata) {
        if (tvMetainfoBlockers(metadata).length) {
          emit(`${attempt}:unsupported-packaging`, "replacing", "Release has no directly playable video; archive extraction is unsupported, trying another release");
          return new RejectedRelease("unsupported", offer.key, metadata.infoHash);
        }
        if (promotion) {
          if (offer.infoHash && offer.infoHash.toLowerCase() !== metadata.infoHash) {
            return new RejectedRelease("blocked", offer.key, metadata.infoHash);
          }
          const playable = metadata.files.filter(file => playableVideoMember(file.path));
          const covered = "cache" in release || await durableStep(ctx, `${prefix}:promotion-coverage`, async () => {
            const decider = services.decider(entry);
            if (!decider.matchPack || !playable.length || playable.length > episodes.length) return false;
            const ids = await decider.matchPack({ entry, episodes, title: offer.title, files: metadata.files });
            return ids.length === episodes.length && new Set(ids).size === ids.length && episodes.every(ep => ids.includes(ep.id));
          });
          if (!covered) { return new RejectedRelease("coverage", offer.key, metadata.infoHash); }
          if (!promotionScope()) return stopPromotion("TV season scope changed before download; existing episodes retained");
        }
      },
      requireReuse: promotion ? metadata => ({
        eligible: () => Boolean(promotionScope()),
        mayRejoin: id => repo.acquisitionDownloads(acquisition.id).some(download => download.id === id),
        assertActive: assertPrefillActive,
        async plan() {
          const selection = promotionSelection();
          if (!selection) return null;
          return new Map(await planSeasonPackPrefill({ repo: ctx.repo, contentRoot: roots.contentRoot,
            selection, metadata, active: assertPrefillActive }));
        },
      }) : undefined,
      pin: inspections ? (location, cache) => {
        if (location.rootId !== "tv") throw new Error("Invalid TV registration root");
        inspections.beforeAdd({ ...checkpoint, attempt, clientId: services.client.id, location: { ...location, rootId: "tv" },
          offer, reason: release.reason, cache });
      } : undefined,
      bind(ref, location, id, metadata, shared) {
        const proof = tvSourceSchema.safeParse({ ref, location, offerKey: offer.key, title: offer.title, provider: offer.provider, manifest: metadata });
        if (proof.success) repo.recordPackEvidence(id, proof.data);
        if (inspections) {
          if (!proof.success) throw new Error("Invalid TV transfer evidence");
          inspections.bind({ ...checkpoint, downloadId: id, source: proof.data, attempt,
            shared, reason: release.reason });
        }
      },
    });
    if (registered === "done") return registered;
    if (!(registered instanceof RejectedRelease)) return { ...release, ...registered };
    if (registered.reason === "reuse")
      emit(`${prefix}:prefill-unavailable`, "retained", "Could not safely prefill this season pack; existing episodes retained");
    return registered;
  };

  type Attached = Evidence<typeof attach>;
  type Resumed = Omit<Extract<Attached, { kind: "new" }>, "offer"> & {
    offer: Pick<ReleaseOffer, "key" | "title" | "provider">;
  };
  const download = async (attachment: Attached | Resumed) => {
    const { plan: { attempt, prefix, skipFileIndexes } } = attachment;
    let releaseEvidence: Pick<ReleaseOffer, "key" | "title" | "provider">;
    let prepared: Awaited<ReturnType<typeof tvSourceFiles>>;
    if (attachment.kind === "reuse") {
      const { reusable } = attachment;
      active();
      if (ctx.repo.releaseHealth.isOfferBlocked({ key: reusable.offerKey, infoHash: reusable.ref.nativeId }))
        return new RejectedRelease("blocked", reusable.offerKey, reusable.ref.nativeId);
      const observation = await services.client.inspect(reusable.ref).catch(missingTorrent);
      active();
      const unavailable = (message: string) => {
        emit(`${prefix}:unavailable`, "replacing", message);
        return new RejectedRelease("reuse", reusable.offerKey, reusable.ref.nativeId);
      };
      if (!observation) return unavailable("Previously verified pack was removed");
      assertDownloadObservation(observation, reusable.ref, reusable.location);
      if (!completeTvSource(reusable, observation)) return unavailable("Previously verified pack is no longer complete");
      try {
        prepared = await tvSourceFiles(reusable, services.client, settings.tv.managedRoot);
      } catch (error) {
        if (!(error instanceof ChangedVideoSource || error instanceof TorrentNotFoundError)) throw error;
        active();
        return unavailable("Previously verified pack is no longer safely reusable; its files changed");
      }
      active();
      ctx.repo.releaseHealth.assertEligible(reusable.offerKey, reusable.ref.nativeId);
      const id = repo.bindDownload(acquisition.id, reusable.ref, reusable.location, reusable.offerKey);
      repo.observeDownload(id, observation);
      releaseEvidence = { key: reusable.offerKey, title: reusable.title, provider: reusable.provider };
    } else {
      const { ref, location, sourceRoot, shared, control, metadata, offer, reason } = attachment;
      if (ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: ref.nativeId }))
        return new RejectedRelease("blocked", offer.key, ref.nativeId);
      releaseEvidence = offer;
      const observeDownload = async () => {
        const seen = await services.client.inspect(ref);
        active();
        if (!matchesTorrent(seen, ref, location))
          throw new Error("TV torrent observation changed identity or layout");
        return seen;
      };
      let verified = 0;
      const resume = async () => {
        active();
        const seen = await observeDownload();
        if (promotion) {
          if (!verified || !retainsSeasonPackPrefill(seen, metadata.size, verified) || !promotionScope())
            throw new TvPromotionRejected("TV season pack can no longer resume safely with local reuse");
          // The client may already have accepted a previous resume.
          if (seen.state === "downloading" || seen.state === "seeding" || seen.complete) return;
        }
        return resumeDownload(services.client, control, seen);
      };
      if (promotion) {
        const canonical = await readCanonicalDownload(roots.contentRoot, sourceRoot);
        if (!canonical?.ready || canonical.clientId !== ref.clientId || canonical.infoHash !== metadata.infoHash || !promotionScope())
          return stopPromotion("TV season pack is no longer in scope or lacks a private download layout; existing episodes retained");
        const priorBytes = pending?.downloadId === control.downloadId ? pending.localBytes : undefined;
        const interval = services.timing?.pollMs ?? 5000;
        verified = await verifySeasonPackPrefill({
          size: metadata.size, priorBytes, allowed: promotionAllowed,
          observe: step => durableStep(ctx, `${prefix}:${step}`, observeDownload),
          verifyLocalPieces: () => durableStep(ctx, `${prefix}:prefill-verify`, async () => {
            if (promotionScope()) await recheckDownload(services.client, control);
          }),
          wait: check => ctx.execution
            ? ctx.execution.sleep(`${prefix}:prefill-wait:${check}`, interval) : Bun.sleep(interval),
        });
        if (verified && priorBytes === undefined) inspections?.verifiedPrefill(control.downloadId, verified);
        if (!promotionScope()) return stopPromotion("TV season pack is no longer in scope; existing episodes retained");
        if (!verified) {
          emit(`${prefix}:prefill-rejected`, "retained", "Transmission could not verify at least half of this season pack locally; download not started");
          return new RejectedRelease("reuse", offer.key, ref.nativeId);
        }
        emit(`${prefix}:prefill-verified`, "downloading", `Verified ${verified} of ${metadata.size} bytes locally before downloading missing pieces`);
      }
      const pack = shared ? tvSourceSchema.parse({ ref, location, offerKey: offer.key, title: offer.title,
        provider: offer.provider, manifest: metadata }) : null;
      let coverageVerified = attachment.kind === "sibling" || !!(pending?.coverageVerified && pending.attempt === attempt &&
        pending.downloadId === control.downloadId);
      if (pack) {
        // Match once per pinned attachment, not on every wake. Publication
        // still requires the actual file-to-episode inspection.
        if (!coverageVerified) {
          const seen = await observeDownload().catch(missingTorrent);
          if (!seen) return new RejectedRelease("reuse",offer.key,ref.nativeId);
          assertDownloadObservation(seen,ref,location);
          if (!completeTvSource(pack,seen)) {
            if (!canWaitForPack(seen) || seen.sizeBytes !== metadata.size ||
                (await coverPack(`${prefix}:shared-coverage`,pack)).length !== episodes.length)
              return new RejectedRelease("coverage",offer.key,ref.nativeId);
            coverageVerified = true;
            active();
            inspections?.bind({...checkpoint,downloadId:control.downloadId,source:pack,attempt,
              shared:true,reason,coverageVerified:true});
          }
        }
        active();
        repo.decision(acquisition.id,{...intake,selection:{title:offer.title,reason},waitingForSources:true,
          waitingPack:{title:offer.title,episodeCount:episodes.length}});
      }
      const rejected = await observe(attachment, attachment.plan, {
        recover: snapshot.lossRecoveryHashes?.includes(metadata.infoHash),
        observation: pack ? { isComplete: seen => completeTvSource(pack, seen),
          canWait: seen => coverageVerified && seen.sizeBytes === metadata.size && canWaitForPack(seen) }
          : { canReplace: () => packs.canReplace(attachment.plan, ref.nativeId) },
        stallStep: "retain-stalled", stallMs: stallDeadlineMs, guardedResume: promotion ? resume : undefined,
        finishPackWait: pack ? () => {
          active();
          repo.decision(acquisition.id, { ...intake, selection: { title: offer.title, provider: offer.provider, reason }, attempt });
        } : undefined,
      });
      if (rejected) return rejected;
      prepared = await tvSourceFiles(tvSourceSchema.parse({ ref, location, offerKey: offer.key, title: offer.title, provider: offer.provider, manifest: metadata }), services.client, settings.tv.managedRoot);
    }
    return { attempt, prefix, skipFileIndexes, prepared, releaseEvidence, reusable: attachment.kind === "reuse" };
  };

  return { layout, attach, download };
}
