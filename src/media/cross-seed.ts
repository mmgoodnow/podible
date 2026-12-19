import type { ObservationWait } from "@podible/engine/observation";
import { retrieveRelease } from "./release-retrieval";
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
import { canReuse } from "./reuse-policy";
import { storagePaths } from "./managed-storage";
import { adoptBookContent } from "../library/book-storage";
import { finalizedCanonicalObject } from "./canonical-download";
import { cachedReleaseMetainfo, MetainfoHttpError } from "../media/offers";
import { queueCrossSeed, assertCrossSeedDemand, crossSeedOffer, type ReuseQueue } from "./seed-queue";
export { queueCrossSeed, assertCrossSeedDemand, crossSeedOffer, type ReuseQueue };
import type { ReleaseOffer } from "./release-offer";
import { assertVideoStorage } from "../media/video-storage";
import { validateSeedLayout } from "./cross-seed-monitor";
import type { TorrentClient, DownloadLocation } from "./torrent-client";
import { executeSeed, seedPlan } from "./seed-execution";
import { isBookCrossSeedScope,
  type OptimisticRegistration, type CrossSeedCommand, type CrossSeedReceipt, type CrossSeedScope, type CrossSeedOutcome } from "./cross-seed-state";
import { reuseDigest, type ReuseCandidateManifest, type ReusePlan, type ReuseSourceFile } from "./reuse-plan";
import { captureReuseFile, captureReuseRoot, materializeReuseLayout, reuseCandidate } from "./reuse-layout";
import { selectedCopies, selectedCopyId } from "./selected-copies";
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

const advertisedIdentity = (hash: string | null) => hash && /^[a-f0-9]{40}$/i.test(hash) ? hash.toLowerCase() : undefined;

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
  const candidate = reuseCandidate(bytes);
  return seedPlan(candidate,await availableSources(repo,settings,command,candidate,ctx),command.policy);
}

async function availableSources(repo:BooksRepo,settings:AppSettings,command:CrossSeedCommand,
  candidate:ReuseCandidateManifest,ctx?:WorkerContext) {
  assertCrossSeedDemand(repo, command.scope);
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
  return [...sources.values()];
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
  }
  return executeSeed<Result>({
    repo:ctx.repo,receipt,client,active,bind,unavailable:finish,watching:watching || !!resume?.poll,
    validate(intent) {
      if (resume?.layout !== signatureOf(intent)) throw Error("Seed registration no longer matches its intent");
    },
    offer,
    owns:hash => ctx.repo.crossSeed.owns(command.scope,client.id,hash),
    sourceBlocked:(id,torrent) => ctx.repo.releaseHealth.isContentFileBlocked(id,torrent),
    sources:candidate => availableSources(ctx.repo,settings,command,candidate,ctx),
    metadata:() => retrieveRelease(offer, () => crossSeedOffer(ctx.repo, command),
        current => adapters.fetchMetainfo?.(current) ?? services?.fetchMetainfo(current, "reuse") ??
          cachedReleaseMetainfo(ctx.repo, current, "reuse")),
    metadataFailure(error) {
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
    },
    refresh:bytes => ctx.repo.trackerAnnounces.currentMetainfo(crossSeedOffer(ctx.repo,command).provider,bytes),
    async storage() {
      const { downloadRoot, contentRoot } = await storageRoots(settings, command.scope);
      active();
      if (isBookCrossSeedScope(command.scope)) {
        await captureReuseRoot({ rootPath: contentRoot, markerName: ".podible-content.json" });
      } else await assertVideoStorage(ctx.repo, contentRoot);
      return {downloadRoot,rootId:formatJobs[command.scope.media].rootId,materialize:adapters.materialize};
    },
    prepare(intent,wait) {
      const layout = signatureOf(intent);
      if (resume?.layout && resume.layout !== layout) throw new Error("Seed identity or layout changed before registration");
      if (!resume?.layout || wait > 0)
        return {to:"waiting",stage:"register",deadline:Date.now()+Math.max(0,wait),state:{...cursor,layout}};
    },
    layout:saved => validateSeedLayout(ctx,saved),
    observation:(saved,id) => ({
      wait:watch({...saved.ref,id},{...cursor,layout:signatureOf(saved)}),
      priorPoll:resume?.poll, delay:adapters.pollMs, limit:adapters.maxPolls,
    }),
    finish(_,record) { record(); return "done"; },
  });
}

