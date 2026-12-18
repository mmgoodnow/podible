import { ownsMaintenance } from "../worker/maintenance-operation";
import { beginRetirementPass } from "@podible/engine/retirement";
import { assertWorkerActive } from "../worker/context";
import { randomUUID } from "node:crypto";
import type { JobRow } from "../app-types";
import { durableStep, workerLog, type WorkerContext } from "../worker/context";
import { stewardshipBindingPage, verifyStewardshipDirectory } from "./torrent-stewardship";
import { privateRetirementDaemon, type RetirementDaemon } from "./torrent-retirement-transmission";
import { findBinding, TorrentRetirement, type TorrentRetirementAdapters } from "./torrent-retirement";
import { createOrphanRetirementFence, idleTorrentUseRevision } from "./torrent-retirement-admission";
import { MINIMUM_SEED_SECONDS } from "./torrent-stewardship-types";
import type { TestRequest } from "./test-requests";
import { nextPackRetirementCandidate } from "../tv/pack-retirement-discovery";

type Review = (ref:{clientId:string;infoHash:string}, run:()=>Promise<{status:string}>)=>Promise<void>;
const settled = ({status}:{status:string}) => status === "retired" || status === "aborted";

function registrationReview(repo:WorkerContext["repo"], pass:Awaited<ReturnType<typeof beginRetirementPass>>):Review {
  return ({clientId,infoHash},run) => pass.consider({
    clientId,nativeId:infoHash,
    busy:() => idleTorrentUseRevision(repo,{clientId,infoHash}) === null,
    run:async () => settled(await run()),
  });
}

/** Bounded discovery and reconciliation; all claims occur within globally locked durable steps. */
export async function processTorrentRetirements(ctx: WorkerContext, job: JobRow,
  batch: { source: "books" | "screen"; offset: number }, adapters: TorrentRetirementAdapters = {}): Promise<void> {
  if (!ownsMaintenance(ctx)) return;
  assertWorkerActive(ctx);
  if (ctx.activeLocks?.has("*")) for (const test of ctx.repo.testRequests?.pending() ?? []) {
    if (test.phase !== "testing") continue;
    assertWorkerActive(ctx);
    ctx.repo.testRequests.release(test);
  }
  if (adapters.daemon === null) return;
  const fence = adapters.fence ?? createOrphanRetirementFence(ctx.repo, { globalMaintenanceHeld: () => ctx.activeLocks?.has("*") === true,
    readIdentityDigest: adapters.readIdentityDigest });
  let daemon;
  try { daemon = adapters.daemon ?? privateRetirementDaemon(); } catch { return; }
  const service = new TorrentRetirement(ctx.repo, { ...adapters, fence, daemon });
  const pass = await beginRetirementPass(service.pending().map(pending => ({
    clientId:pending.clientId,nativeId:pending.infoHash,
    async run() {
      try {
        return settled(await durableStep(ctx, `retirement:reconcile:${pending.operationId}`, () => service.execute(ctx, job, {
          operationId: pending.operationId, source: pending.source, clientId: pending.clientId, infoHash: pending.infoHash,
          ...(pending.testItem && { testItem: pending.testItem }),
          ...(pending.packNomination && { packNomination: pending.packNomination }),
        })));
      } catch {
        assertWorkerActive(ctx);
        workerLog(ctx, `[stewardship] Retirement ${pending.operationId} could not be reconciled; its admission fence remains closed.`);
        return false;
      }
    },
  })),adapters.now);
  const review = registrationReview(ctx.repo,pass);
  for (const test of ctx.repo.testRequests?.pending() ?? []) {
    // Age only avoids needless reads; it never authorizes record removal.
    if ((adapters.now ?? Date.now)() - Date.parse(test.createdAt) < MINIMUM_SEED_SECONDS * 1000) continue;
    try {
      await durableStep(ctx, `retirement:test:${test.kind}:${test.itemId}`, () =>
        retireTestRequest(ctx, job, test, service, daemon, review));
    } catch {
      assertWorkerActive(ctx);
      workerLog(ctx, `[stewardship] Test retirement deferred for ${test.kind} #${test.itemId}.`);
    }
  }
  const pack = await durableStep(ctx, "retirement:pack-discovery", () => {
    const pending = service.pending();
    if (pending.length >= 5 || pending.filter(intent => intent.packNomination).length >= 2) return null;
    const candidate = nextPackRetirementCandidate(ctx.repo, daemon.clientId);
    if (!candidate) return null;
    const operationId = ctx.maintenance ? ctx.maintenance.reserve("pack:" + candidate.infoHash, 2) : randomUUID();
    return operationId ? { ...candidate, operationId } : null;
  });
  if (pack) {
    try { await review(pack, () => durableStep(ctx, `retirement:pack-execute:${pack.operationId}`, () => service.execute(ctx, job, pack))); }
    catch {
      assertWorkerActive(ctx);
      workerLog(ctx, `[stewardship] Pack retirement ${pack.operationId} was deferred; no broader removal will be attempted.`);
    }
  }
  const current = stewardshipBindingPage(ctx.repo, batch.source, batch.offset, 50, daemon.clientId);
  const eligible = new Set<string>();
  for (let offset = 0; offset < current.scannedCount; offset += 20) {
    for (const item of service.preview({ source: batch.source, offset: batch.offset + offset, limit: Math.min(20, current.scannedCount - offset) }).items)
      if (item.eligible) eligible.add(item.bindingKey);
  }
  let attempts = pack ? 1 : 0;
  for (const binding of current.bindings) {
    if (attempts >= 2 || service.pending().length >= 5) break;
    if (!eligible.has(binding.key)) continue;
    const operationId = await durableStep(ctx, `retirement:operation:${binding.key}`, () =>
      ctx.maintenance ? ctx.maintenance.reserve("binding:" + binding.key, 2) : randomUUID());
    if (!operationId) break;
    const locator = { operationId, source:batch.source,clientId:binding.clientId,infoHash:binding.hash };
    await review(locator, () => durableStep(ctx, `retirement:execute:${binding.key}`, () => service.execute(ctx, job, locator)));
    attempts++;
  }
}

export async function retireTestRequest(ctx: WorkerContext, job: JobRow, test: TestRequest,
  service: TorrentRetirement, daemon: RetirementDaemon, review?:Review) {
  if (!ownsMaintenance(ctx) || !ctx.activeLocks?.has("*")) throw new Error("Test retirement requires exclusive maintenance");
  assertWorkerActive(ctx);
  const repo = ctx.repo, registrations = repo.testRequests.inventory(test);
  if (!registrations) return;
  const source = test.kind === "book" ? "books" : "screen";
  const testItem = { kind: test.kind, itemId: test.itemId };
  for (const { clientId, hash } of registrations) {
    const locator = { source, clientId, infoHash: hash } as const;
    const binding = findBinding(repo, locator);
    if (!binding || clientId !== daemon.clientId || binding.media !== ({ book: "books", movie: "movies", tv: "tv" })[test.kind]) return;
    if (test.phase === "withdrawn") {
      const registration = repo.registrations.review(locator);
      if (registration.status === "retired") continue;
      if (registration.status !== "idle") return;
      review ??= registrationReview(repo,await beginRetirementPass([]));
      const operationId = ctx.maintenance ? ctx.maintenance.reserve("test:" + binding.key, 2) : randomUUID();
      if (operationId) await review(locator, () => service.execute(ctx, job, { ...locator, operationId, testItem }));
      return;
    }
    await verifyStewardshipDirectory(repo, binding);
    if (!service.canWithdraw(binding,await daemon.read(binding))) return;
  }
  repo.transaction(() => {
    assertWorkerActive(ctx);
    if (test.phase === "withdrawn") repo.testRequests.finish(test);
    else if (registrations.every(r => idleTorrentUseRevision(repo, { clientId: r.clientId, infoHash: r.hash }) !== null))
      repo.testRequests.withdraw(repo, test, registrations);
  });
}
