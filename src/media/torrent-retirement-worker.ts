import { log, ownsMaintenance, type LogSink, type Maintenance, type Repository } from "../runtime/capabilities";
import { beginRetirementPass, type RetirementGroup } from "@podible/engine/retirement";
import type { JobRow } from "../app-types";
import { observedSeedFloor, findBinding, stewardshipBindingPage, verifyStewardshipDirectory } from "./torrent-stewardship";
import { daemonRemovalProof, privateRetirementDaemon, type RetirementDaemon } from "./torrent-retirement-transmission";
import { TorrentRetirement, type TorrentRetirementAdapters } from "./torrent-retirement";
import { idleTorrentUseRevision } from "./torrent-retirement-admission";
import type { TestRequest } from "./test-requests";
import { nextPackRetirementCandidate } from "../tv/pack-retirement-discovery";

type Operation = Parameters<TorrentRetirement["execute"]>[2];

/** Bounded discovery and reconciliation; all claims occur within the global maintenance lock. */
export async function processTorrentRetirements(ctx: Repository & LogSink & Maintenance<"key" | "reserve">, job: JobRow,
  batch: { source: "books" | "screen"; offset: number }, adapters: TorrentRetirementAdapters = {}): Promise<void> {
  if (!ownsMaintenance(ctx)) return;
  const active = ctx.assertOperationActive;
  for (const test of ctx.repo.testRequests?.pending() ?? []) {
    if (test.phase !== "testing") continue;
    active();
    ctx.repo.testRequests.release(test);
  }
  if (adapters.daemon === null) return;
  let daemon: RetirementDaemon;
  try { daemon = adapters.daemon ?? privateRetirementDaemon(); } catch { return; }
  const service = new TorrentRetirement(ctx.repo, { ...adapters, daemon });
  const {maintenance} = ctx;
  const limit = 2;
  function review(operation: Omit<Operation,"operationId">, key: string, prior?: string) {
    const {clientId,infoHash} = operation;
    return {
      clientId, nativeId:infoHash,
      busy:() => idleTorrentUseRevision(ctx.repo,{clientId,infoHash}) === null,
      async run() {
        const operationId = prior ?? maintenance.reserve(key,limit);
        if (!operationId) return {status:"blocked" as const};
        return service.execute(ctx,job,{...operation,operationId});
      },
    };
  }
  const deferred = (message:string) => () => {
    active();
    log(ctx, `[stewardship] ${message}`);
  };
  const now = adapters.now ?? Date.now;
  await beginRetirementPass(service.pending().map(({operationId,source,clientId,infoHash,testItem,packNomination}) => ({
    ...review({source,clientId,infoHash,testItem,packNomination},"",operationId),
    deferred:deferred(`Retirement ${operationId} could not be reconciled; its admission fence remains closed.`),
  })),now,[
    () => (ctx.repo.testRequests?.pending() ?? []).map((test: TestRequest): RetirementGroup => {
      const {kind, itemId, createdAt} = test;
      const source = kind === "book" ? "books" : "screen";
      const failed = deferred(`Test retirement deferred for ${kind} #${itemId}.`);
      return {
        createdAt, withdrawn:test.phase === "withdrawn", deferred:failed,
        inventory() {
          active();
          const registrations = ctx.repo.testRequests.inventory(test);
          if (!registrations) return null;
          const members = registrations.map(({clientId, hash}) => {
            const locator = { source, clientId, infoHash:hash } as const;
            const binding = findBinding(ctx.repo,locator);
            if (!binding || clientId !== daemon.clientId || binding.media !== ({book:"books",movie:"movies",tv:"tv"})[kind])
              throw Error("Test registration ownership changed");
            return {
              ...review({...locator,testItem:{kind,itemId}},"test:" + binding.key), deferred:failed,
              retired:() => ctx.repo.registrations.review(locator).status === "retired",
              seedFloor:() => observedSeedFloor(ctx.repo,binding),
              async observe() {
                await verifyStewardshipDirectory(ctx.repo,binding);
                active();
                return daemonRemovalProof(binding,await daemon.read(binding),now());
              },
            };
          });
          return {
            members,
            transaction(effect) { active(); ctx.repo.transaction(effect); },
            withdraw: () => ctx.repo.testRequests.withdraw(ctx.repo,test,registrations),
            finish: () => ctx.repo.testRequests.finish(test),
          };
        },
      };
    }),
    () => {
      const pending = service.pending();
      if (pending.length >= 5 || pending.filter(intent => intent.packNomination).length >= 2) return [];
      const candidate = nextPackRetirementCandidate(ctx.repo,daemon.clientId);
      if (!candidate) return [];
      return [{
        ...review(candidate,"pack:" + candidate.infoHash),
        deferred:deferred("Pack retirement was deferred; no broader removal will be attempted."),
      }];
    },
    function* bindings() {
      const current = stewardshipBindingPage(ctx.repo, batch.source, batch.offset, 50, daemon.clientId);
      for (const binding of current.bindings) {
        if (service.reviewOrphan(binding, now()).eligible)
          yield review({source:batch.source,clientId:binding.clientId,infoHash:binding.hash},"binding:" + binding.key);
      }
    },
  ], {limit, available: () => service.pending().length < 5});
}
