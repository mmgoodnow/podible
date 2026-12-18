import { ownsMaintenance } from "../worker/maintenance-operation";
import { beginRetirementPass } from "@podible/engine/retirement";
import { assertWorkerActive } from "../worker/context";
import type { JobRow } from "../app-types";
import { workerLog, type WorkerContext } from "../worker/context";
import { stewardshipBindingPage, verifyStewardshipDirectory } from "./torrent-stewardship";
import { privateRetirementDaemon, type RetirementDaemon } from "./torrent-retirement-transmission";
import { findBinding, TorrentRetirement, type TorrentRetirementAdapters } from "./torrent-retirement";
import { createOrphanRetirementFence, idleTorrentUseRevision } from "./torrent-retirement-admission";
import { MINIMUM_SEED_SECONDS } from "./torrent-stewardship-types";
import type { TestRequest } from "./test-requests";
import { nextPackRetirementCandidate } from "../tv/pack-retirement-discovery";

type Operation = Parameters<TorrentRetirement["execute"]>[2];

function registrationReview(ctx:WorkerContext, job:JobRow, service:TorrentRetirement, operation:Operation) {
  const {clientId,infoHash} = operation;
  return {
    clientId,nativeId:infoHash,
    busy:() => idleTorrentUseRevision(ctx.repo,{clientId,infoHash}) === null,
    async run() {
      const {status} = await service.execute(ctx,job,operation);
      return status === "retired" || status === "aborted";
    },
  };
}

/** Bounded discovery and reconciliation; all claims occur within the global maintenance lock. */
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
  let daemon: RetirementDaemon;
  try { daemon = adapters.daemon ?? privateRetirementDaemon(); } catch { return; }
  const service = new TorrentRetirement(ctx.repo, { ...adapters, fence, daemon });
  const review = (operation:Operation) => registrationReview(ctx,job,service,operation);
  const deferred = (message:string) => () => {
    assertWorkerActive(ctx);
    workerLog(ctx, `[stewardship] ${message}`);
  };
  const now = adapters.now ?? Date.now;
  let attempts = 0;
  await beginRetirementPass(service.pending().map(({operationId,source,clientId,infoHash,testItem,packNomination}) => ({
    ...review({operationId,source,clientId,infoHash,...(testItem && {testItem}),...(packNomination && {packNomination})}),
    deferred:deferred(`Retirement ${operationId} could not be reconciled; its admission fence remains closed.`),
  })),now,[
    async function* tests() {
      for (const test of ctx.repo.testRequests?.pending() ?? []) {
        if (now() - Date.parse(test.createdAt) < MINIMUM_SEED_SECONDS * 1000) continue;
        const failed = deferred(`Test retirement deferred for ${test.kind} #${test.itemId}.`);
        const candidate = await testCandidate(ctx,job,test,service,daemon).catch(failed);
        if (candidate) yield {...candidate,deferred:failed};
      }
    },
    () => {
      const pending = service.pending();
      if (pending.length >= 5 || pending.filter(intent => intent.packNomination).length >= 2) return [];
      const candidate = nextPackRetirementCandidate(ctx.repo,daemon.clientId);
      if (!candidate) return [];
      const operationId = ctx.maintenance.reserve("pack:" + candidate.infoHash,2);
      if (!operationId) return [];
      attempts++;
      return [{
        ...review({...candidate,operationId}),
        deferred:deferred(`Pack retirement ${operationId} was deferred; no broader removal will be attempted.`),
      }];
    },
    function* bindings() {
      const current = stewardshipBindingPage(ctx.repo, batch.source, batch.offset, 50, daemon.clientId);
      const eligible = new Set<string>();
      for (let offset = 0; offset < current.scannedCount; offset += 20) {
        for (const item of service.preview({ source: batch.source, offset: batch.offset + offset, limit: Math.min(20, current.scannedCount - offset) }).items)
          if (item.eligible) eligible.add(item.bindingKey);
      }
      for (const binding of current.bindings) {
        if (attempts >= 2 || service.pending().length >= 5) break;
        if (!eligible.has(binding.key)) continue;
        const operationId = ctx.maintenance.reserve("binding:" + binding.key,2);
        if (!operationId) break;
        attempts++;
        yield review({operationId,source:batch.source,clientId:binding.clientId,infoHash:binding.hash});
      }
    },
  ]);
}

export async function retireTestRequest(ctx: WorkerContext, job: JobRow, test: TestRequest,
  service: TorrentRetirement, daemon: RetirementDaemon) {
  const candidate = await testCandidate(ctx,job,test,service,daemon);
  if (candidate) await beginRetirementPass([],Date.now,[() => [candidate]]);
}

async function testCandidate(ctx: WorkerContext, job: JobRow, test: TestRequest,
  service: TorrentRetirement, daemon: RetirementDaemon) {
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
      const operationId = ctx.maintenance.reserve("test:" + binding.key, 2);
      if (operationId) return registrationReview(ctx,job,service,{ ...locator, operationId, testItem });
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
