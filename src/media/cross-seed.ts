import { ReuseStepFailure } from "./reuse-failure";
import { MetainfoHold } from "./metainfo-client";
import path from "node:path";
import { promises as fs } from "node:fs";
import bencode from "bencode";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { AppSettings, JobRow } from "../app-types";
import { durableStep, type WorkerContext } from "../worker/context";
import { inspectMetainfo } from "./metainfo";
import { managedTransmission, managedTvTransmission, managedBookTransmission } from "./managed-transmission";
import { adoptBookContent } from "../library/book-storage";
import { finalizedCanonicalObject } from "./canonical-download";
import { cachedReleaseMetainfo, MetainfoHttpError } from "../media/offers";
import { torrentFileRole } from "./content-file-role";
import { recordIndexerTraffic } from "./indexer-traffic";
import { matchesTorrent } from "./download-lifecycle";
import { releaseOfferFromResult, type ReleaseOffer } from "./release-offer";
import { assertVideoStorage } from "../media/video-storage";
import { seedControls } from "./transfer-controls";
import { validateSeedLayout } from "./cross-seed-monitor";
import type { TorrentClient } from "./torrent-client";
import { withTorrentRegistration } from "./torrent-use";
import { registerTransfer } from "./transfer-manager";
import { crossSeedCommandSchema, crossSeedCommandHash, crossSeedStateKey, isBookCrossSeedScope, optimisticRegistrationFits,
  type OptimisticRegistration, type CrossSeedCommand, type CrossSeedReceipt, type CrossSeedScope, type CrossSeedOutcome, type CrossSeedOrigin } from "./cross-seed-state";
import { planContentReuse, reuseDigest, type ReuseCandidateManifest, type ReusePlan, type ReuseSourceFile } from "./reuse-plan";
import { captureReuseFile, captureReuseRoot, materializeReuseLayout, prepareReuseLayoutRoot, publishedReuseLayoutCapabilities } from "./reuse-layout";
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
const root = (settings: AppSettings, scope: CrossSeedScope) => path.resolve(isBookCrossSeedScope(scope)
  ? settings.libraryRoot : scope.media === "tv" ? settings.tv.managedRoot : settings.movies.managedRoot);
const storageRoots = async (settings: AppSettings, scope: CrossSeedScope) => {
  if (isBookCrossSeedScope(scope)) {
    const libraryRoot = await fs.realpath(root(settings, scope));
    return { contentRoot: path.join(libraryRoot, ".podible", "content"), downloadRoot: path.join(libraryRoot, ".podible", "downloads") };
  }
  return { contentRoot: path.join(root(settings, scope), "objects"), downloadRoot: path.join(root(settings, scope), "downloads") };
};
const configuredClient = async (settings: AppSettings, scope: CrossSeedScope) => isBookCrossSeedScope(scope)
  ? managedBookTransmission((await storageRoots(settings, scope)).downloadRoot) : scope.media === "tv"
    ? managedTvTransmission(settings.tv.managedRoot) : managedTransmission(settings.movies.managedRoot);
const configuration = (settings: AppSettings, scope: CrossSeedScope) => createHash("sha256")
  .update(JSON.stringify([root(settings, scope), settings.prowlarr, settings.torznab])).digest("hex");

type ReuseDemand = Pick<BooksRepo, "getBookRow"> & {
  movies: Pick<BooksRepo["movies"], "target">;
  tv: Pick<BooksRepo["tv"], "target">;
  retention: Pick<BooksRepo["retention"], "get">;
};
type ReuseOffers = Pick<BooksRepo, "getJsonState"> & {
  releaseInbox: Pick<BooksRepo["releaseInbox"], "entries">;
};
export type ReuseQueue = ReuseDemand & ReuseOffers & Pick<BooksRepo, "transaction" | "createJob" | "setJsonState"> & {
  crossSeed: Pick<BooksRepo["crossSeed"], "contentRevision" | "receipt">;
};

export function assertCrossSeedDemand(repo: ReuseDemand, scope: CrossSeedScope) {
  if (isBookCrossSeedScope(scope)) {
    if (!repo.getBookRow(scope.targetId)) throw new Error("Reuse book is missing");
    return;
  }
  const intent = repo.retention.get({ namespace: scope.media === "tv" ? "tv-target" : "movie-target", id: String(scope.targetId) });
  const target = scope.media === "tv" ? repo.tv.target(scope.targetId) : repo.movies.target(scope.targetId);
  if (!target || intent?.desiredPresence === "evicted") throw new Error("Reuse target is missing or intentionally evicted");
}

export function crossSeedOffer(repo: ReuseOffers, command: Pick<CrossSeedCommand, "scope" | "releaseId" | "selectionCopyId">) {
  if (command.selectionCopyId) return selectedCopyOffer(repo, command.scope, command.selectionCopyId);
  if (!command.releaseId) throw new Error("Missing reuse candidate");
  const entry = repo.releaseInbox.entries([command.releaseId])[0];
  if (!entry || entry.result.mediaType !== command.scope.media) throw new Error("Reuse release is not a retained result for this media type");
  return releaseOfferFromResult(entry.result);
}

export function queueCrossSeed(repo: ReuseQueue, raw: z.input<typeof crossSeedCommandSchema>, origin?: CrossSeedOrigin) {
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
      ...(offer.inboxId ? { feedReleaseId: offer.inboxId } : {}),
      origin: origin ?? (command.selectionCopyId ? "acquisition-search" : "manual") };
    repo.setJsonState(crossSeedStateKey(command.operationId), receipt);
    return receipt;
  });
}

/** Called after canonical import, before Plex verification; each copy is independently recoverable. */
export function queueSelectedCrossSeeds(repo: ReuseQueue, scope: CrossSeedScope, acquisitionId: number, selectedKey: string) {
  return repo.transaction(() => {
    const revision = repo.crossSeed.contentRevision(scope);
    return selectedCopies(repo, scope, acquisitionId, selectedKey).map(copy => {
      const pointer = `cross-seed:selected-latest:${copy.id}`;
      const previousId = repo.getJsonState<string>(pointer);
      const previous = previousId ? repo.crossSeed.receipt(previousId) : null;
      // Never transfer an existing daemon registration/layout to a new operation UUID.
      if (previous && previous.outcome?.kind !== "incompatible" && (!previous.outcome || previous.outcome.torrentId !== undefined || previous.outcome.infoHash !== undefined ||
        previous.outcome.kind === "seeding" || previous.outcome.kind === "unsupported")) return previous;
      const receipt = queueCrossSeed(repo, { operationId: selectedCopyId(`${copy.id}:${revision}`), scope, selectionCopyId: copy.id });
      repo.setJsonState(pointer, receipt.command.operationId);
      return receipt;
    });
  });
}

export function reuseCandidate(bytes: Uint8Array): ReuseCandidateManifest {
  const meta = inspectMetainfo(bytes);
  const decoded = bencode.decode(Buffer.from(bytes)) as { info: { "piece length": number; pieces: Uint8Array } };
  const pieces = Buffer.from(decoded.info.pieces), pieceHashes: string[] = [];
  for (let i = 0; i < pieces.length; i += 20) pieceHashes.push(pieces.subarray(i, i + 20).toString("hex"));
  return { identity: { v1: meta.infoHash }, files: meta.files.map(file => ({ ...file,
    role: torrentFileRole(file.path) })),
    v1: { pieceLength: decoded.info["piece length"], pieceHashes } };
}

/** Read a bounded pool of exact registered objects, not a synthetic season/torrent. */
export async function crossSeedPlan(repo: BooksRepo, settings: AppSettings, command: CrossSeedCommand,
  bytes: Uint8Array, ctx?: WorkerContext): Promise<ReusePlan> {
  assertCrossSeedDemand(repo, command.scope);
  const candidate = reuseCandidate(bytes);
  const { contentRoot } = await storageRoots(settings, command.scope);
  if (!isBookCrossSeedScope(command.scope)) await assertVideoStorage(repo, contentRoot);
  const ownedRoot = await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
  const sizes = [...new Set(candidate.files.map(file => file.size))];
  const sources: ReuseSourceFile[] = [];
  const run = async <T>(name: string, work: () => Promise<T> | T): Promise<T> => {
    if (!ctx) return work();
    try { return await durableStep(ctx, name, work); }
    catch (error) {
      if (!ctx.execution && name.startsWith("reuse:inventory:")) ReuseStepFailure.fail("inventory", error);
      throw error;
    }
  };
  for (const page of repo.crossSeed.filePages(command.scope, sizes)) {
    sources.push(...await run(`reuse:inventory:files:${reuseDigest([ownedRoot, page])}`, async () => {
      const members: ReuseSourceFile[] = [];
      for (const file of page) {
        effectCheckpoint();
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
            if (repo.releaseHealth.isContentFileBlocked(file.id)) continue;
            z.string().uuid().parse(file.id);
            if (!file.relative_path.startsWith(`files/${file.id.slice(0, 2)}/${file.id}.`)) throw new Error("Reuse source is not in its registered UUID layout");
            sourcePath = path.resolve(contentRoot, file.relative_path);
          }
          const source = await captureReuseFile({ root: ownedRoot, sourceId: file.id, sourcePath });
          if (source.size === file.size_bytes) members.push(source);
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
        }
      }
      return members;
    }));
  }
  const completed = await completedCanonicalReuseSources({ repo, scope: command.scope, root: ownedRoot,
    downloadRoot: (await storageRoots(settings, command.scope)).downloadRoot,
    sizes, run });
  const byPath = new Map(sources.map(source => [source.path, source]));
  for (const source of completed) if (!byPath.has(source.path)) byPath.set(source.path, source);
  return run("reuse:plan:assemble", () => planContentReuse({ candidate, sources: [...byPath.values()], policy: { version: 1,
    minReuseRatio: command.policy.minimumReuseRatio, maxExtraDownloadBytes: command.policy.maximumExtraBytes } }));
}

const continuation = z.object({
  v: z.literal(1), config: z.string(), offer: z.string(), client: z.string(),
  attempted: z.boolean().optional(), holds: z.number().int().min(0).max(3).optional(),
  layout: z.string().nullable(), poll: z.number().int().nonnegative(),
}).strict();
type Cursor = z.infer<typeof continuation>;
type Result = "done" | { to: "waiting"; stage: string; deadline: number; state: Cursor };

export async function processCrossSeed(ctx: WorkerContext, job: JobRow,
  adapters: CrossSeedAdapters = ctx.crossSeedAdapters ?? {}): Promise<"done"> {
  if (!ctx.execution) throw new Error("Torrent reuse requires durable execution");
  const result = await runSeed(ctx, job, adapters);
  if (result !== "done") throw new Error("Unexpected application continuation");
  return result;
}

export async function stepSeed(ctx: WorkerContext, job: JobRow, stage: string, state: string | null) {
  if (ctx.execution || !ctx.assertOperationActive) throw new Error("Missing application ownership");
  const cursor = state === null ? undefined : continuation.parse(JSON.parse(state));
  if (stage !== (!cursor ? "plan" : !cursor.layout ? "cooldown" : cursor.poll ? "observe-seed" : "register"))
    throw new Error("Invalid seed continuation");
  return runSeed(ctx, job, ctx.crossSeedAdapters ?? {}, cursor);
}

async function runSeed(ctx: WorkerContext, job: JobRow, adapters: CrossSeedAdapters, resume?: Cursor): Promise<Result> {
  const { operationId } = z.object({ operationId: z.string().uuid() }).strict().parse(JSON.parse(job.payload_json ?? "{}"));
  const receipt = ctx.repo.crossSeed.receipt(operationId);
  if (!receipt || receipt.jobId !== job.id) throw new Error("Unknown reuse execution");
  if (receipt.outcome) return "done";
  const { command } = receipt, settings = ctx.getSettings();
  const expected = await durableStep(ctx, "reuse:configuration", () => configuration(settings, command.scope));
  const active = () => {
    if (ctx.execution) ctx.execution.assertActive();
    else ctx.assertOperationActive!();
    assertCrossSeedDemand(ctx.repo, command.scope);
    if (configuration(ctx.getSettings(), command.scope) !== expected) throw new Error("Reuse configuration changed"); };
  const finish = async (outcome: Omit<CrossSeedOutcome, "at">, sourceIds: string[] = []) => {
    await durableStep(ctx, "reuse:outcome", () => {
      active(); ctx.repo.crossSeed.recordOutcome(receipt, { ...outcome, at: new Date().toISOString() }, sourceIds);
    });
    return "done" as const;
  };
  active();
  const services = command.scope.media === "movie" ? ctx.movieServices : command.scope.media === "tv" ? ctx.tvServices : undefined;
  const offer = crossSeedOffer(ctx.repo, command);
  const client = adapters.client?.(command.scope) ?? services?.client ?? await configuredClient(settings, command.scope);
  const native: Cursor | undefined = ctx.execution ? undefined : {
    v: 1, config: expected, client: client.id, offer: reuseDigest([offer.key, receipt.commandHash]), layout: null, poll: 0,
  };
  if (resume && (native?.config !== resume.config || native.client !== resume.client || native.offer !== resume.offer))
    throw new Error("Seed configuration or offer changed");
  const signatureOf = ({ ref, location, planId }: Pick<OptimisticRegistration, "ref" | "location" | "planId">) =>
    reuseDigest([ref.clientId, ref.nativeId, location.rootId, location.relativePath, planId]);
  const registered = native && ctx.repo.crossSeed.optimisticRegistration(operationId);
  if (registered) {
    if (registered.status !== "monitoring" || resume?.layout !== signatureOf(registered))
      throw new Error("Seed registration no longer matches its intent");
    const validate = () => validateSeedLayout(ctx, registered);
    await validate();
    return observe(registered, validate);
  }
  if (resume?.poll) throw new Error("Missing seed registration");
  const advertisedHash = /^[a-f0-9]{40}$/i.test(offer.infoHash ?? "") ? offer.infoHash!.toLowerCase() : null;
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
  const fetchMetadata = async () => {
    const current = crossSeedOffer(ctx.repo, command);
    if (current.key !== offer.key) throw new Error("Reuse candidate changed identity");
    const bytes = await (adapters.fetchMetainfo?.(current) ?? services?.fetchMetainfo(current, "reuse") ??
      cachedReleaseMetainfo(ctx.repo, current, "reuse"));
    return Buffer.from(bytes).toString("base64");
  };
  // Keep old successful string checkpoints replayable. A proxy 429 says nothing
  // about the underlying cause. Park this candidate without holding its lane.
  const attempt = async () => {
    try { return await fetchMetadata(); }
    catch (error) {
      if (error instanceof MetainfoHold) return { delay: error.retryAfterMs, held: true };
      if (!(error instanceof MetainfoHttpError) || error.status !== 429) {
        if (native) ReuseStepFailure.fail("metainfo", error);
        throw error;
      }
      return { delay: error.retryAfterMs };
    }
  };
  let first = await durableStep(ctx, "reuse:metainfo", attempt);
  const attempted = resume?.attempted ?? !!resume;
  // A different candidate hit the proxy's cooldown. Wait outside the effect
  // without consuming this candidate's real retry or inventing an HTTP result.
  for (let i = resume?.holds ?? 0; typeof first !== "string" && first.held; i++) {
    if (i >= 3 || resume?.layout) throw new MetainfoHold(first.delay);
    if (native) return { to: "waiting", deadline: Date.now() + first.delay, stage: "cooldown",
      state: { ...native, attempted, holds: i + 1 } };
    await ctx.execution!.sleep("reuse:hold:" + i, first.delay);
    active();
    first = await durableStep(ctx, "reuse:hold:check:" + i, attempt);
  }
  let encoded: string;
  if (typeof first === "string") encoded = first;
  else {
    if (native) {
      if (attempted) ReuseStepFailure.fail("metainfo", new MetainfoHttpError(429, first.delay));
      return { to: "waiting", deadline: Date.now() + first.delay, stage: "cooldown",
        state: { ...native, holds: resume?.holds ?? 0, attempted: true } };
    }
    await ctx.execution!.sleep("reuse:metainfo:cooldown", first.delay);
    active();
    encoded = await ctx.execution!.run("reuse:metainfo:retry", fetchMetadata, { retry: false });
  }
  const bytes = Buffer.from(encoded, "base64"), metadata = inspectMetainfo(bytes);
  active();
  if (ctx.repo.releaseHealth.isOfferBlocked({ ...crossSeedOffer(ctx.repo, command), infoHash: metadata.infoHash }))
    return finish({ kind: "skipped", reason: "Candidate is a confirmed nuked release" });
  if (ctx.repo.crossSeed.owns(command.scope, client.id, metadata.infoHash))
    return finish({ kind: "skipped", reason: "Target already owns this torrent identity", infoHash: metadata.infoHash });
  const identity = { clientId: client.id, nativeId: metadata.infoHash };
  if (ctx.repo.reuseTorrent(identity) && ctx.repo.crossSeed.registrationOwner(identity) !== operationId)
    return finish({ kind: "skipped", reason: "Torrent identity already belongs to another registered operation", infoHash: metadata.infoHash });
  // Preserve any completed legacy plan and its layout identity across upgrades.
  const saved = await durableStep<ReusePlan | null>(ctx, "reuse:plan", () => null);
  const plan = saved ?? await crossSeedPlan(ctx.repo, settings, command, bytes, ctx);
  const sourceBlocked = () => plan.files.some(file => file.source && ctx.repo.releaseHealth.isContentFileBlocked(file.source.id));
  if (sourceBlocked()) return finish({ kind: "skipped", reason: "Reuse source was confirmed nuked after planning" });
  if (plan.status === "rejected" || !plan.summary.likelyReuseBytes) return finish({ kind: "skipped", reason: plan.reasons.join("; ") || "No reusable registered files" });
  const { downloadRoot, contentRoot } = await storageRoots(settings, command.scope);
  const destination = path.join(downloadRoot, "reuse");
  await durableStep(ctx, "reuse:prepare", async () => {
    active();
    if (isBookCrossSeedScope(command.scope)) {
      await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
    } else await assertVideoStorage(ctx.repo, contentRoot);
    await fs.mkdir(downloadRoot, { recursive: true });
    if (await fs.realpath(downloadRoot) !== downloadRoot) throw new Error("Reuse download root traverses a symlink");
    return prepareReuseLayoutRoot({ rootPath: destination, ownerId: client.id });
  });
  // Revalidate layout receipts on every retry, including a lost stage checkpoint.
  active();
  const destinationRoot = await captureReuseRoot({ rootPath: destination, markerName: ".podible-reuse-root.json", ownerId: client.id });
  if (client.capabilities.optimisticSeeding) {
    if (!client.capabilities.readOnlySeeding || !client.resumeSeedOnly)
      return finish({ kind: "unsupported", reason: "Optimistic reuse requires persistent no-download protection" });
    if (ctx.repo.crossSeed.isIncompatible(metadata.infoHash, plan.id))
      return finish({ kind: "incompatible", reason: "This candidate and source layout previously failed a client piece check", planId: plan.id });
    if (plan.files.some(file => !file.source || file.source.size !== file.size))
      return finish({ kind: "unsupported", reason: "Client cannot seed an incomplete layout without a bulk check; no hash scan was requested" });
    const materializeOptimistic = async () => (adapters.materialize ?? materializeReuseLayout)({ plan, root: destinationRoot,
      capabilities: await publishedReuseLayoutCapabilities(destinationRoot, plan) ?? { cow: "unavailable", symlinkMode: "optimistic-read-only" },
      verification: "optimistic" });
    const staged = await durableStep(ctx, "reuse:optimistic:layout", materializeOptimistic);
    if (staged.status !== "ready") return finish({ kind: staged.status === "unsupported" ? "unsupported" : "skipped", reason: staged.reason });
    const replay = await materializeOptimistic();
    if (replay.status !== "ready" || replay.dataPath !== staged.dataPath) throw new Error("Optimistic reuse layout changed");
    const dataPath = await fs.realpath(staged.dataPath);
    if (!dataPath.startsWith(destination + path.sep)) throw new Error("Optimistic reuse escaped its pinned root");
    const location = { rootId: isBookCrossSeedScope(command.scope) ? "books" : command.scope.media === "tv" ? "tv" : "movies",
      relativePath: path.relative(downloadRoot, dataPath) };
    if (!optimisticRegistrationFits({ planId: plan.id, ref: identity, location, plan }))
      return finish({ kind: "unsupported", reason: "Reuse plan exceeds the 32 MiB ownership record limit", planId: plan.id });
    // Transmission's native fast-add requires file mtimes strictly older than its second-resolution added date.
    let latestMtime = -Infinity;
    for (let start = 0; start < plan.files.length; start += 32) {
      active();
      const times = await Promise.all(plan.files.slice(start, start + 32).map(async file =>
        Number((await fs.stat(path.join(dataPath, file.candidatePath), { bigint: true })).mtimeNs / 1_000_000n)));
      latestMtime = Math.max(latestMtime, ...times);
    }
    const wait = Math.ceil(latestMtime / 1000) * 1000 + 1000 - Date.now();
    if (wait > 60_000) return finish({ kind: "unsupported", reason: "Source modification time is in the future; refused a bulk client check" });
    if (native) {
      const layout = signatureOf({ ref: identity, location, planId: plan.id });
      if (resume?.layout && resume.layout !== layout) throw new Error("Seed identity or layout changed before registration");
      if (!resume?.layout || wait > 0) {
        // Commit the exact intent before calling the client. A lost acknowledgement
        // can then use the same idempotent, seed-only add, never a replacement.
        return { to: "waiting", stage: "register", deadline: Date.now() + Math.max(0, wait), state: { ...native, layout } };
      }
    }
    if (wait > 0) await ctx.execution!.sleep("reuse:optimistic:older-files", wait);
    const ref = await durableStep(ctx, "reuse:optimistic:add", () => withTorrentRegistration(ctx.repo, { clientId: client.id, infoHash: metadata.infoHash }, async () => {
      active();
      if (ctx.repo.crossSeed.isIncompatible(metadata.infoHash, plan.id) || sourceBlocked()) throw new Error("Optimistic reuse source is no longer eligible");
      const owner = ctx.repo.crossSeed.registrationOwner(identity);
      if (ctx.repo.reuseTorrent(identity) && owner !== operationId) return { skipped: true as const };
      if (native && owner === operationId && ctx.repo.reuseTorrent(identity)) {
        const observed = await client.inspect(identity);
        if (!matchesTorrent(observed, identity, location) || !observed.seedOnly || observed.sizeBytes !== metadata.size)
          throw new Error("Reserved seed lost its layout or download protection");
        return identity;
      }
      const result = await registerTransfer(client, {
        mode: "seed-only", infoHash: metadata.infoHash,
        metainfo: ctx.repo.trackerAnnounces.currentMetainfo(crossSeedOffer(ctx.repo, command).provider, bytes),
        location,
      });
      ctx.repo.reserveReuseTorrent(result, location, crossSeedOffer(ctx.repo, command).key, command.scope, operationId);
      return result;
    }));
    if ("skipped" in ref) return finish({ kind: "skipped", reason: "Torrent identity already belongs to another registered operation", infoHash: metadata.infoHash });
    ctx.repo.crossSeed.recordOptimistic(operationId, { planId: plan.id, ref, location, plan });
    return observe(ctx.repo.crossSeed.optimisticRegistration(operationId)!, materializeOptimistic);

  }
  return finish({ kind: "unsupported", reason: "Client does not support optimistic seed-only admission; no bulk hash scan was requested" });

  async function observe(registration: OptimisticRegistration, materializeOptimistic: () => Promise<unknown>): Promise<Result> {
    const { ref, location, plan } = registration, signature = signatureOf(registration);
    const metadata = { infoHash: ref.nativeId, size: plan.summary.totalBytes };
    const torrent = ctx.repo.reuseTorrent(ref);
    if (!torrent || torrent.id !== registration.torrentId || plan.id !== registration.planId ||
        ref.clientId !== client.id || plan.candidate.identity.v1 !== ref.nativeId)
      throw new Error("Seed registration changed");
    const sourceBlocked = () => plan.files.some(file => file.source && ctx.repo.releaseHealth.isContentFileBlocked(file.source.id));
    const controls = seedControls(client, ctx.repo.crossSeed, registration, active);
    const check = async (requireSeedOnly = true) => {
      active();
      if (ctx.repo.crossSeed.registrationOwner(ref) !== operationId) throw new Error("Optimistic registration ownership changed");
      if (sourceBlocked() || ctx.repo.crossSeed.isIncompatible(metadata.infoHash, plan.id)) throw new Error("Optimistic registration is no longer eligible");
      const observation = await client.inspect(ref);
      if (!matchesTorrent(observation, ref, location) || observation.sizeBytes !== metadata.size)
        throw new Error("Optimistic registration lost its identity or layout");
      if (requireSeedOnly && observation.seedOnly !== true) throw new Error("Shared torrent lost its no-download file selection");
      return observation;
    };
    try {
      for (let poll = resume?.poll ?? 0; poll < (adapters.maxPolls ?? 1200); poll++) {
        const observed = await check();
        if (observed.integrityError === "piece-mismatch") {
          await durableStep(ctx, "reuse:optimistic:incompatible", () => withTorrentRegistration(ctx.repo, { clientId: ref.clientId, infoHash: ref.nativeId }, async () => {
            await controls.reconcileMismatch(() => validateSeedLayout(ctx, registration), observed);
          }));
          return finish({ kind: "incompatible", reason: "Client reported a piece mismatch; only the incompatible registration was removed",
            infoHash: metadata.infoHash, torrentId: torrent.id, planId: plan.id, verification: "assumed" });
        }
        if (observed.state === "checking") {
          await controls.pause(observed);
          return finish({ kind: "stalled", reason: "Client attempted a bulk check instead of optimistic seeding; registration paused",
            infoHash: metadata.infoHash, torrentId: torrent.id, planId: plan.id, verification: "assumed" });
        }
        if (observed.complete && observed.state === "seeding")
          return finish({ kind: "seeding", reason: "Seeding without a bulk hash scan; client checks requested pieces lazily",
            infoHash: metadata.infoHash, torrentId: torrent.id, planId: plan.id, verification: "assumed", totalBytes: metadata.size,
            reusedBytes: metadata.size, downloadedBytes: 0 },
            plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
        if (observed.complete && observed.state === "inactive" && observed.errorKind !== "storage" && observed.errorKind !== "unknown") {
          await materializeOptimistic();
          await controls.startSeeding(await check());
        } else if (observed.errorKind === "storage" || observed.errorKind === "unknown") {
          await controls.pause(observed);
          return finish({ kind: "stalled", reason: "Local engine error while admitting optimistic seed; registration paused",
            infoHash: metadata.infoHash, torrentId: torrent.id, planId: plan.id, verification: "assumed" });
        }
        if (native) return { to: "waiting", stage: "observe-seed", deadline: Date.now() + (adapters.pollMs ?? 500),
          state: { ...native, layout: signature, poll: poll + 1 } };
        await ctx.execution!.sleep(`reuse:optimistic:wait:${poll}`, adapters.pollMs ?? 500);
      }
      await controls.pause(await check());
      return finish({ kind: "stalled", reason: "Client did not admit the optimistic seed within its bounded window",
        infoHash: metadata.infoHash, torrentId: torrent.id, planId: plan.id, verification: "assumed" });
    } catch (error) {
      try { await controls.pause(await check(false)); } catch { /* Keep the original identity/cancellation failure. */ }
      throw error;
    }
  }
}

