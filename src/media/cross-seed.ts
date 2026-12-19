import type { ObservationWait } from "@podible/engine/observation";
import { readRelease, retrieveRelease } from "./release-retrieval";
import { ReuseStepFailure } from "./reuse-failure";
import { MetainfoHold } from "./metainfo-client";
import path from "node:path";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { AppSettings, JobRow } from "../app-types";
import type { WorkerContext } from "../worker/context";
import { managedClient } from "./managed-transmission";
import { formatJobs, managedRoots } from "./formats";
import { canReuse, reusePolicy, type ReuseDemand } from "./reuse-policy";
import { storagePaths } from "./managed-storage";
import { adoptBookContent } from "../library/book-storage";
import { finalizedCanonicalObject } from "./canonical-download";
import { cachedReleaseMetainfo, MetainfoHttpError } from "../media/offers";
import { recordIndexerTraffic } from "./indexer-traffic";
import { matchesTorrent } from "./download-lifecycle";
import { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";
import { assertVideoStorage } from "../media/video-storage";
import { seedControls } from "./transfer-controls";
import { validateSeedLayout } from "./cross-seed-monitor";
import type { TorrentClient, DownloadLocation, TorrentSnapshot, TorrentRef } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import { executeSeed } from "./seed-execution";
import { observePinnedTransfer } from "./transfer-manager";
import { crossSeedCommandSchema, crossSeedCommandHash, isBookCrossSeedScope, optimisticRegistrationFits,
  type OptimisticRegistration, type CrossSeedCommand, type CrossSeedReceipt, type CrossSeedScope, type CrossSeedOutcome, type CrossSeedOrigin } from "./cross-seed-state";
import { planContentReuse, reuseDigest, type ReusePlan, type ReuseSourceFile } from "./reuse-plan";
import { captureReuseFile, captureReuseRoot, materializeReuseLayout, reuseCandidate } from "./reuse-layout";
import { selectedCopies, selectedCopyOffer, selectedCopyId } from "./selected-copies";
import { completedCanonicalReuseSources } from "./reuse-source-inventory";
import { effectCheckpoint } from "../runtime/execution-effects";

export type CrossSeedAdapters = {
  client?: (scope: CrossSeedScope) => TorrentClient;
  fetchMetainfo?: (offer: ReleaseOffer) => Promise<Uint8Array>;
  materialize?: typeof materializeReuseLayout;
  pollMs?: number;
  maxPolls?: number;
};
const root = (settings: AppSettings, scope: CrossSeedScope) =>
  path.resolve(managedRoots[formatJobs[scope.media].rootId].storageRoot(settings));
const storageRoots = (settings: AppSettings, scope: CrossSeedScope) => storagePaths(settings, formatJobs[scope.media].rootId);
const configuredClient = async (settings: AppSettings, scope: CrossSeedScope) => {
  const { rootId } = formatJobs[scope.media];
  return managedClient(rootId, (await storagePaths(settings, rootId)).downloadRoot);
};
const configuration = (settings: AppSettings, scope: CrossSeedScope) => createHash("sha256")
  .update(JSON.stringify([root(settings, scope), settings.prowlarr, settings.torznab])).digest("hex");

type ReuseOffers = Pick<BooksRepo, "selections"> & {
  releaseInbox: Pick<BooksRepo["releaseInbox"], "entries">;
};
export type ReuseQueue = ReuseDemand & ReuseOffers & Pick<BooksRepo, "transaction" | "createJob" | "getJobStatus"> & {
  crossSeed: Pick<BooksRepo["crossSeed"], "saveReceipt" | "contentRevision" | "receipt" | "hasFiles" | "hasRegistration" | "optimisticRegistration" | "attemptsForOffer">;
};

export function assertCrossSeedDemand(repo: ReuseDemand, scope: CrossSeedScope) {
  const problem = reusePolicy[scope.media].demandProblem(repo, scope.targetId);
  if (problem) throw new Error(problem);
}

export function crossSeedOffer(repo: ReuseOffers, command: Pick<CrossSeedCommand, "scope" | "releaseId" | "selectionCopyId">) {
  if (command.selectionCopyId) return selectedCopyOffer(repo, command.scope, command.selectionCopyId);
  if (!command.releaseId) throw new Error("Missing reuse candidate");
  const entry = repo.releaseInbox.entries([command.releaseId])[0];
  if (!entry || entry.result.mediaType !== command.scope.media) throw new Error("Reuse release is not a retained result for this media type");
  return releaseOfferFromResult(entry.result);
}

const advertisedIdentity = (hash: string | null) => hash && /^[a-f0-9]{40}$/i.test(hash) ? hash.toLowerCase() : undefined;

export function queueCrossSeed(repo: ReuseQueue, raw: z.input<typeof crossSeedCommandSchema>, origin?: CrossSeedOrigin, inventoryRevision?: string) {
  const command = crossSeedCommandSchema.parse(raw), commandHash = crossSeedCommandHash(command);
  return repo.transaction(() => {
    const previous = repo.crossSeed.receipt(command.operationId);
    if (previous) {
      // A lost enqueue acknowledgement may replay after policy defaults change.
      // Preserve the original receipt when only the retired total-size cap differs.
      const sameBudgets = previous.command.policy.version === 1 && command.policy.version === 2 &&
        previous.command.policy.minimumReuseRatio === command.policy.minimumReuseRatio &&
        previous.command.policy.maximumExtraBytes === command.policy.maximumExtraBytes &&
        crossSeedCommandHash({ ...command, policy: previous.command.policy }) === previous.commandHash;
      if (previous.commandHash !== commandHash && !sameBudgets) throw new Error("Reuse operation UUID belongs to another command");
      return previous;
    }
    assertCrossSeedDemand(repo, command.scope);
    const offer = crossSeedOffer(repo, command);
    const job = repo.createJob({ type: "torrent_reuse", payload: { operationId: command.operationId },
      idempotencyKey: `torrent-reuse:${command.operationId}`, maxAttempts: 3 });
    const receipt: CrossSeedReceipt = { command, commandHash, jobId: job.id, createdAt: new Date().toISOString(),
      offerKey: offer.key, inventoryRevision, advertisedHash: advertisedIdentity(offer.infoHash),
      ...(offer.inboxId ? { feedReleaseId: offer.inboxId } : {}),
      origin: origin ?? (command.selectionCopyId ? "acquisition-search" : "manual") };
    repo.crossSeed.saveReceipt(receipt);
    return receipt;
  });
}

type Match = { selectionCopyId: string; origin: "acquisition-search" }
  | { releaseId: number; origin: "rss" | "autobrr" }
  | { releaseId: number; origin: "backfill-history" | "backfill-search"; backfillId: string };

function stillOwnsReuse(repo: ReuseQueue, receipt: CrossSeedReceipt) {
  const registration = repo.crossSeed.optimisticRegistration(receipt.command.operationId);
  return (registration && registration.status !== "removed") || repo.crossSeed.hasRegistration(receipt) ||
    ["queued", "running"].includes(repo.getJobStatus(receipt.jobId) ?? "");
}

/** Discovery supplies evidence, not a new right to register the same offer. */
export function queueMatchedReuse(repo: ReuseQueue, scope: CrossSeedScope, matches: Match[]) {
  return repo.transaction(() => {
    if (!matches.length || !canReuse(repo, scope)) return [];
    const revision = repo.crossSeed.contentRevision(scope);
    return matches.map(match => {
      const source = "releaseId" in match ? { releaseId: match.releaseId } : { selectionCopyId: match.selectionCopyId };
      const offer = crossSeedOffer(repo, { scope, ...source });
      const rescan = "backfillId" in match ? match.backfillId : null;
      const operationId = selectedCopyId(JSON.stringify([scope.media, scope.targetId, offer.key, revision, rescan]));
      const releaseId = source.releaseId ?? offer.inboxId;
      // A new explicit scan can retry a terminal result. An in-flight operation
      // or a live layout always wins, even when more files have arrived.
      const attempts = repo.crossSeed.attemptsForOffer(scope, offer.key, advertisedIdentity(offer.infoHash));
      const previous = attempts.find(row => stillOwnsReuse(repo, row)) ??
        attempts.find(row => row.command.operationId === operationId || (!rescan && row.inventoryRevision === revision));
      if (previous) {
        const origins = previous.origins ?? (previous.origin ? [previous.origin] : []);
        const link = releaseId && previous.command.selectionCopyId && !previous.feedReleaseId;
        if (link || !origins.includes(match.origin)) {
          const linked = { ...previous, ...(link ? { feedReleaseId: releaseId } : {}),
            origins: [...new Set([...origins, match.origin])] };
          repo.crossSeed.saveReceipt(linked);
          return { receipt: linked, queued: false };
        }
        return { receipt: previous, queued: false };
      }
      const receipt = queueCrossSeed(repo, { operationId, scope, ...source }, match.origin, revision);
      return { receipt, queued: true };
    });
  });
}

/** Called after canonical import, before Plex verification; each copy is independently recoverable. */
export function queueSelectedCrossSeeds(repo: ReuseQueue, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  return repo.transaction(() => queueMatchedReuse(repo, scope, selectedCopies(repo, scope, acquisitionId, selectedKey)
    .map(copy => ({ selectionCopyId: copy.id, origin: "acquisition-search" }))).map(row => row.receipt));
}

export { reuseCandidate } from "./reuse-layout";

/** Read a bounded pool of exact registered objects, not a synthetic season/torrent. */
export async function crossSeedPlan(repo: BooksRepo, settings: AppSettings, command: CrossSeedCommand,
  bytes: Uint8Array, ctx?: WorkerContext): Promise<ReusePlan> {
  assertCrossSeedDemand(repo, command.scope);
  const candidate = reuseCandidate(bytes);
  const { contentRoot, downloadRoot } = await storageRoots(settings, command.scope);
  if (!isBookCrossSeedScope(command.scope)) await assertVideoStorage(repo, contentRoot);
  const ownedRoot = await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
  const sizes = [...new Set(candidate.files.map(file => file.size))];
  const sources = new Map<string, ReuseSourceFile>();
  try {
    for (const page of repo.crossSeed.filePages(command.scope, sizes)) {
      for (const file of page) {
        effectCheckpoint();
        if (repo.releaseHealth.isContentFileBlocked(file.id)) continue;
        try {
          let sourcePath: string;
          if (isBookCrossSeedScope(command.scope)) {
            sourcePath = file.relative_path;
            const relative = path.relative(contentRoot, sourcePath);
            if (!path.isAbsolute(sourcePath) || path.resolve(sourcePath) !== sourcePath ||
              (!/^files\/[a-f0-9]{2}\/[a-f0-9]{64}\/content(?:\.[a-z0-9]{1,16})?$/.test(relative) &&
                !await finalizedCanonicalObject(contentRoot, sourcePath)))
              throw new Error("Reuse book source is not registered canonical content");
            // Verify existing ownership without entering the helper's adoption branch.
            if (await adoptBookContent(settings.libraryRoot, sourcePath) !== sourcePath)
              throw new Error("Reuse book source ownership changed");
          } else {
            z.string().uuid().parse(file.id);
            if (!file.relative_path.startsWith(`files/${file.id.slice(0, 2)}/${file.id}.`)) throw new Error("Reuse source is not in its registered UUID layout");
            sourcePath = path.resolve(contentRoot, file.relative_path);
          }
          const source = await captureReuseFile({ root: ownedRoot, sourceId: file.id, sourcePath });
          if (source.size === file.size_bytes) sources.set(source.path, source);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
      }
    }
    const completed = await completedCanonicalReuseSources({ repo, scope: command.scope, root: ownedRoot, downloadRoot, sizes });
    for (const source of completed) if (!sources.has(source.path)) sources.set(source.path, source);
  } catch (error) {
    if (ctx) ReuseStepFailure.fail("inventory", error);
    throw error;
  }
  return planContentReuse({ candidate, sources: [...sources.values()], policy: { version: 1,
    minReuseRatio: command.policy.minimumReuseRatio, maxExtraDownloadBytes: command.policy.maximumExtraBytes } });
}

const continuation = z.object({
  v: z.literal(1), config: z.string(), offer: z.string(), client: z.string(),
  attempted: z.boolean().optional(), holds: z.number().int().min(0).max(3).optional(),
  layout: z.string().nullable(), poll: z.number().int().nonnegative(),
}).strict();
type Cursor = z.infer<typeof continuation>;
type Result = "done" | { to: "waiting"; stage: string; deadline: number; state: Cursor };

export async function stepSeed(ctx: WorkerContext, job: JobRow, stage: string, state: unknown,
  watch:(transfer:{id:string;clientId:string;nativeId:string},cursor:Cursor)=>ObservationWait): Promise<Result> {
  const guard = ctx.assertOperationActive;
  if (!guard) throw new Error("Missing application ownership");
  const adapters = ctx.crossSeedAdapters ?? {};
  const resume = state === null ? undefined : continuation.parse(state);
  const watching = stage === "observe-transfer";
  if (watching ? !resume?.layout : stage !== (!resume ? "plan" : !resume.layout ? "cooldown" : resume.poll ? "observe-seed" : "register"))
    throw new Error("Invalid seed continuation");
  const { operationId } = z.object({ operationId: z.string().uuid() }).strict().parse(JSON.parse(job.payload_json ?? "{}"));
  const receipt = ctx.repo.crossSeed.receipt(operationId);
  if (!receipt || receipt.jobId !== job.id) throw new Error("Unknown reuse execution");
  if (receipt.outcome) return "done";
  const { command } = receipt, settings = ctx.getSettings();
  const expected = configuration(settings, command.scope);
  const active = () => {
    guard();
    assertCrossSeedDemand(ctx.repo, command.scope);
    if (configuration(ctx.getSettings(), command.scope) !== expected) throw new Error("Reuse configuration changed");
  };
  const finish = (outcome: Omit<CrossSeedOutcome, "at">, sourceIds: string[] = []) => {
    active();
    ctx.repo.crossSeed.recordOutcome(receipt, { ...outcome, at: new Date().toISOString() }, sourceIds);
    return "done" as const;
  };
  active();
  const services = command.scope.media === "movie" ? ctx.movieServices : command.scope.media === "tv" ? ctx.tvServices : undefined;
  const offer = crossSeedOffer(ctx.repo, command);
  const blocked = (plan: ReusePlan) =>
    ctx.repo.releaseHealth.isOfferBlocked({ key: offer.key, infoHash: plan.candidate.identity.v1 ?? null }) ||
    plan.files.some(({ source }) => source && ctx.repo.releaseHealth.isContentFileBlocked(source.id, source.sourceTorrentId));
  const client = adapters.client?.(command.scope) ?? services?.client ?? await configuredClient(settings, command.scope);
  const cursor: Cursor = {
    v: 1, config: expected, client: client.id, offer: reuseDigest([offer.key, receipt.commandHash]), layout: null, poll: 0,
  };
  if (resume && (cursor.config !== resume.config || cursor.client !== resume.client || cursor.offer !== resume.offer))
    throw new Error("Seed configuration or offer changed");
  const signatureOf = ({ ref, location, planId }: Pick<OptimisticRegistration, "ref" | "location" | "planId">) =>
    reuseDigest([ref.clientId, ref.nativeId, location.rootId, location.relativePath, planId]);
  // Even a rejected offer may already have a paused torrent in the daemon.
  function bind(input:NonNullable<ReturnType<BooksRepo["crossSeed"]["pendingAdd"]>>) {
    if (!ctx.repo.reuseTorrent(input.ref))
      ctx.repo.reserveReuseTorrent(input.ref,input.location,offer.key,command.scope,operationId);
    ctx.repo.crossSeed.recordOptimistic(operationId,input);
  }
  const pending = ctx.repo.crossSeed.pendingAdd(operationId);
  if (pending) {
    const { ref, location, plan } = pending;
    if (resume?.layout !== signatureOf(pending) || ref.clientId !== client.id)
      throw new Error("Pending seed changed identity");
    const key = {clientId:ref.clientId,infoHash:ref.nativeId};
    await withRegistrationLock(key, async () => {
      const seen = await observePinnedTransfer(client, ref, location, guard);
      ctx.repo.transaction(() => {
        if (seen === "absent") {
          if (ctx.repo.reuseTorrent(ref)) throw new Error("Reserved torrent missing from client");
          ctx.repo.crossSeed.clearAdd(operationId);
        } else {
          if (seen.sizeBytes !== plan.summary.totalBytes) throw new Error("Pending seed changed size");
          bind(pending);
        }
        ctx.repo.registrations.settleAdd(key,operationId,false);
      });
    });
  }
  const registered = ctx.repo.crossSeed.optimisticRegistration(operationId);
  if (registered) {
    if (registered.status !== "monitoring" || resume?.layout !== signatureOf(registered))
      throw new Error("Seed registration no longer matches its intent");
    return execute(registered.ref,registered.plan,registered);
  }
  if (watching || resume?.poll) throw new Error("Missing seed registration");
  const advertisedHash = advertisedIdentity(offer.infoHash);
  const prefetchedSkip = ctx.repo.releaseHealth.isOfferBlocked(offer) ? "Candidate is a confirmed nuked release" :
    advertisedHash && ctx.repo.crossSeed.owns(command.scope, client.id, advertisedHash) ? "Target already owns this torrent identity" :
    advertisedHash && ctx.repo.reuseTorrent({ clientId: client.id, nativeId: advertisedHash }) &&
      ctx.repo.crossSeed.registrationOwner({ clientId: client.id, nativeId: advertisedHash }) !== operationId
      ? "Torrent identity already belongs to another registered operation" : null;
  if (prefetchedSkip) {
    recordIndexerTraffic(ctx.repo, "reuse", "metainfo_prefiltered");
    return finish({ kind: "skipped", reason: prefetchedSkip, ...(advertisedHash ? { infoHash: advertisedHash } : {}) });
  }
  if (!client.capabilities.pausedAdd || !client.capabilities.derivedLayouts || !client.capabilities.metainfoVersions.includes(1)) {
    recordIndexerTraffic(ctx.repo, "reuse", "metainfo_prefiltered");
    return finish({ kind: "unsupported", reason: "Client cannot safely add this paused derived v1 layout" });
  }
  const fetchMetadata = () => retrieveRelease(offer, () => crossSeedOffer(ctx.repo, command),
    current => adapters.fetchMetainfo?.(current) ?? services?.fetchMetainfo(current, "reuse") ??
      cachedReleaseMetainfo(ctx.repo, current, "reuse"));
  let encoded: string;
  try { encoded = await fetchMetadata(); }
  catch (error) {
    const holds = resume?.holds ?? 0, attempted = resume?.attempted ?? !!resume;
    // A proxy hold caused by another candidate doesn't spend this one's retry.
    if (error instanceof MetainfoHold) {
      if (holds >= 3 || resume?.layout) throw error;
      return { to: "waiting", deadline: Date.now() + error.retryAfterMs, stage: "cooldown",
        state: { ...cursor, attempted, holds: holds + 1 } };
    }
    if (!(error instanceof MetainfoHttpError) || error.status !== 429 || attempted)
      return ReuseStepFailure.fail("metainfo", error);
    return { to: "waiting", deadline: Date.now() + error.retryAfterMs, stage: "cooldown",
      state: { ...cursor, holds, attempted: true } };
  }
  const { metainfo: bytes, metadata } = readRelease(encoded, advertisedHash);
  active();
  if (ctx.repo.releaseHealth.isOfferBlocked({ ...crossSeedOffer(ctx.repo, command), infoHash: metadata.infoHash }))
    return finish({ kind: "skipped", reason: "Candidate is a confirmed nuked release" });
  if (ctx.repo.crossSeed.owns(command.scope, client.id, metadata.infoHash))
    return finish({ kind: "skipped", reason: "Target already owns this torrent identity", infoHash: metadata.infoHash });
  const identity = { clientId: client.id, nativeId: metadata.infoHash };
  const key = {clientId:client.id,infoHash:metadata.infoHash};
  // A previous send can outlive the process lock without a bound torrent yet.
  const claimed = () => ctx.repo.registrations.state(key).users.some(u=>u.operationId!==operationId)
    || (!!ctx.repo.reuseTorrent(identity) && ctx.repo.crossSeed.registrationOwner(identity) !== operationId);
  if (claimed())
    return finish({ kind: "skipped", reason: "Torrent identity already belongs to another registered operation", infoHash: metadata.infoHash });
  const plan = await crossSeedPlan(ctx.repo, settings, command, bytes, ctx);
  if (blocked(plan)) return finish({ kind: "skipped", reason: "Reuse source was confirmed nuked after planning" });
  if (plan.status === "rejected" || !plan.summary.likelyReuseBytes) return finish({ kind: "skipped", reason: plan.reasons.join("; ") || "No reusable registered files" });
  const { downloadRoot, contentRoot } = await storageRoots(settings, command.scope);
  active();
  if (isBookCrossSeedScope(command.scope)) {
    await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
  } else await assertVideoStorage(ctx.repo, contentRoot);
  if (client.capabilities.optimisticSeeding) {
    if (!client.capabilities.readOnlySeeding || !client.resumeSeedOnly)
      return finish({ kind: "unsupported", reason: "Optimistic reuse requires persistent no-download protection" });
    if (ctx.repo.crossSeed.isIncompatible(metadata.infoHash, plan.id))
      return finish({ kind: "incompatible", reason: "This candidate and source layout previously failed a client piece check", planId: plan.id });
    return execute(identity,plan,{downloadRoot,bytes,claimed});
  }
  return finish({ kind: "unsupported", reason: "Client does not support optimistic seed-only admission; no bulk hash scan was requested" });

  function execute(ref:TorrentRef,plan:ReusePlan,source:OptimisticRegistration | {
    downloadRoot:string; bytes:Uint8Array; claimed():boolean;
  }) {
    const metadata = {infoHash:ref.nativeId,size:plan.summary.totalBytes};
    const key = {clientId:ref.clientId,infoHash:ref.nativeId};
    const seed = (location:DownloadLocation) => ({ref,location,planId:plan.id,plan});
    const fresh = "downloadRoot" in source ? source : undefined;
    let registration = "location" in source ? source : undefined;
    return executeSeed<Result,TorrentSnapshot>({
      repo:ctx.repo,operationId,identity:ref,plan,client,active,unavailable:finish,
      layout:"location" in source ? {location:source.location} : {
        downloadRoot:source.downloadRoot,rootId:formatJobs[command.scope.media].rootId,materialize:adapters.materialize,
      },
      register:fresh && {
        prepare(location,wait) {
          if (!optimisticRegistrationFits(seed(location)))
            return finish({kind:"unsupported",reason:"Reuse plan exceeds the 32 MiB ownership record limit",planId:plan.id});
          const layout = signatureOf(seed(location));
          if (resume?.layout && resume.layout !== layout) throw new Error("Seed identity or layout changed before registration");
          if (!resume?.layout || wait > 0)
            return {to:"waiting",stage:"register",deadline:Date.now()+Math.max(0,wait),state:{...cursor,layout}};
        },
        // Pending adds have already been reconciled before offer lookup.
        async prior() { return "fresh"; },
        decline() {
          if (fresh.claimed()) return finish({kind:"skipped",reason:"Torrent identity already belongs to another registered operation",infoHash:ref.nativeId});
          if (ctx.repo.crossSeed.isIncompatible(ref.nativeId,plan.id) || blocked(plan))
            throw new Error("Optimistic reuse source is no longer eligible");
          if (ctx.repo.reuseTorrent(ref)) throw new Error("Missing seed registration");
        },
        metainfo:() => ctx.repo.trackerAnnounces.currentMetainfo(crossSeedOffer(ctx.repo,command).provider,fresh.bytes),
        pin:location => ctx.repo.crossSeed.prepareAdd(operationId,seed(location)),
        bind:location => bind(seed(location)),
      },
      async monitor(location) {
        const saved = registration ?? ctx.repo.crossSeed.optimisticRegistration(operationId);
        if (!saved || signatureOf(saved) !== signatureOf(seed(location))) throw new Error("Seed registration changed");
        registration = saved;
        await validateSeedLayout(ctx,saved);
        const signature = signatureOf(saved);
        const torrent = ctx.repo.reuseTorrent(ref);
        if (!torrent || torrent.id !== saved.torrentId || saved.plan.id !== saved.planId)
          throw new Error("Seed registration changed");
        const controls = seedControls(client, ctx.repo.crossSeed, saved, active);
        const check = async (requireSeedOnly = true) => {
          active();
          if (ctx.repo.crossSeed.registrationOwner(ref) !== operationId) throw new Error("Optimistic registration ownership changed");
          const observation = await client.inspect(ref);
          if (!matchesTorrent(observation, ref, location) || observation.sizeBytes !== metadata.size)
            throw new Error("Optimistic registration lost its identity or layout");
          if (requireSeedOnly && observation.seedOnly !== true) throw new Error("Shared torrent lost its no-download file selection");
          if (requireSeedOnly && (blocked(plan) || ctx.repo.crossSeed.isIncompatible(metadata.infoHash, plan.id)))
            throw new Error("Optimistic registration is no longer eligible");
          return observation;
        };
        return {
          wait:watch({...ref,id:"torrent:" + torrent.id},{...cursor,layout:signature}),
          priorPoll:resume?.poll, delay:adapters.pollMs, limit:adapters.maxPolls, read:check, pause:controls.pause,
          protect:async () => controls.pause(await check(false)),
          async start() {
            await validateSeedLayout(ctx, saved);
            await controls.startSeeding(await check());
          },
          mismatch: observed => withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId}, async () => {
            await controls.reconcileMismatch(() => validateSeedLayout(ctx,saved),observed);
          }),
        };
      },
      finish(outcome) {
        const evidence = {...outcome,infoHash:ref.nativeId,torrentId:registration!.torrentId,planId:plan.id,verification:"assumed" as const};
        if (outcome.kind !== "seeding") return finish(evidence);
        return finish({...evidence,totalBytes:metadata.size,reusedBytes:metadata.size,downloadedBytes:0},
          plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
      },
    });
  }
}

