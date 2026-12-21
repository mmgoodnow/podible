import type { SelectionStore } from "@podible/lifecycle/selections";
import type { JobStatus } from "../app-types";
import type { SyncTransactionCallback } from "../db-transaction";
import type { ReleaseInboxRepo } from "./release-inbox";
import type { z } from "zod";
import { canReuse, reusePolicy, type ReuseDemand } from "./reuse-policy";
import { selectedCopyOffer, selectedCopyId } from "./selected-copies";
import { releaseOfferFromResult } from "./release-offer";
import {
  crossSeedCommandSchema, seedCommandHash,
  type CrossSeedRepo, type CrossSeedScope, type CrossSeedCommand, type CrossSeedOrigin, type CrossSeedReceipt, type SeedCommand, type SeedReceipt,
} from "./cross-seed-state";

type ReuseOffers = {
  selections: Pick<SelectionStore, "copy">;
  releaseInbox: Pick<ReleaseInboxRepo, "entries">;
};
type Attempts = {
  getJobStatus(id: number): JobStatus | null;
  crossSeed: Pick<CrossSeedRepo, "optimisticRegistration" | "hasRegistration" | "saveReceipt">;
};
type Enqueue = {
  createJob(input: { type: "torrent_reuse"; payload: { operationId: string }; idempotencyKey: string; maxAttempts: number }): { id: number };
  crossSeed: Pick<CrossSeedRepo, "saveReceipt">;
};
type MatchQueue = ReuseDemand & ReuseOffers & Attempts & Enqueue & {
  transaction<T>(action: SyncTransactionCallback<T>): T;
  crossSeed: Pick<CrossSeedRepo, "contentRevision" | "receipt" | "hasFiles" | "attemptsForOffer">;
};

export type ReuseQueue = MatchQueue & {
  selections: Pick<SelectionStore, "keys" | "remember" | "forSource">;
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

// Discovery supplies evidence, not a new right to register the same offer.
export function matchOffer<R extends SeedReceipt>(repo:Attempts,
  attempts:R[], target:[string,string|number], key:string, revision:string, origin:CrossSeedOrigin,
  releaseId:number|null|undefined, rescan:string|null, create:(id:string)=>R) {
  const id = selectedCopyId(JSON.stringify([...target,key,revision,rescan]));
  const previous = attempts.find(row=>{
    const registration = repo.crossSeed.optimisticRegistration(row.command.operationId);
    return (registration && registration.status!=="removed") || repo.crossSeed.hasRegistration(row) ||
      ["queued","running"].includes(repo.getJobStatus(row.jobId) ?? "");
  }) ?? attempts.find(row=>row.command.operationId===id || (!rescan && row.inventoryRevision===revision));
  if (!previous) return {receipt:create(id),queued:true};
  const origins = previous.origins ?? (previous.origin ? [previous.origin] : []);
  const link = releaseId && !previous.feedReleaseId && previous.origin==="acquisition-search";
  if (link || !origins.includes(origin)) {
    const receipt = {...previous,...link && {feedReleaseId:releaseId},origins:[...new Set([...origins,origin])]};
    repo.crossSeed.saveReceipt(receipt);
    return {receipt,queued:false};
  }
  return {receipt:previous,queued:false};
}

export function queueCrossSeed(repo: MatchQueue, raw: z.input<typeof crossSeedCommandSchema>,
  origin?: CrossSeedOrigin, inventoryRevision?: string): CrossSeedReceipt {
  const command = crossSeedCommandSchema.parse(raw);
  return repo.transaction(() => enqueueSeed(repo,command,repo.crossSeed.receipt(command.operationId),()=>{
    assertCrossSeedDemand(repo,command.scope);
    const offer = crossSeedOffer(repo,command);
    return {offerKey:offer.key,infoHash:offer.infoHash,inventoryRevision,feedReleaseId:offer.inboxId ?? undefined,
      origin:origin ?? (command.selectionCopyId ? "acquisition-search" : "manual")};
  }));
}

export function enqueueSeed<C extends SeedCommand>(
  repo: Enqueue, command:C, previous:SeedReceipt<C>|null,
  resolve:()=>{offerKey:string;infoHash?:string|null;inventoryRevision?:string;feedReleaseId?:number;origin:CrossSeedOrigin},
):SeedReceipt<C> {
  const commandHash = seedCommandHash(command);
  if (previous) {
    // A lost enqueue acknowledgement may replay after retirement of the v1 total-size cap.
    const prior = previous.command.policy;
    const sameBudgets = "scope" in command && prior.version === 1 && command.policy.version === 2 &&
      prior.minimumReuseRatio === command.policy.minimumReuseRatio &&
      prior.maximumExtraBytes === command.policy.maximumExtraBytes &&
      seedCommandHash({ ...command, policy: prior }) === previous.commandHash;
    if (previous.commandHash !== commandHash && !sameBudgets)
      throw new Error("Reuse operation UUID belongs to another command");
    return previous;
  }
  const {infoHash,...facts} = resolve();
  const advertisedHash = infoHash && /^[a-f0-9]{40}$/i.test(infoHash) ? infoHash.toLowerCase() : undefined;
  const {operationId} = command;
  const job = repo.createJob({type:"torrent_reuse",payload:{operationId},idempotencyKey:"torrent-reuse:"+operationId,maxAttempts:3});
  const receipt = {...facts,advertisedHash,jobId:job.id,command,commandHash,createdAt:new Date().toISOString()};
  repo.crossSeed.saveReceipt(receipt);
  return receipt;
}

const advertisedIdentity = (hash: string | null) => hash && /^[a-f0-9]{40}$/i.test(hash) ? hash.toLowerCase() : undefined;

type Match = { selectionCopyId: string; origin: "acquisition-search" }
  | { releaseId: number; origin: "rss" | "autobrr" }
  | { releaseId: number; origin: "backfill-history" | "backfill-search"; backfillId: string };

export function queueMatchedReuse(repo: MatchQueue, scope: CrossSeedScope, matches: Match[]) {
  return repo.transaction(() => {
    if (!matches.length || !canReuse(repo, scope)) return [];
    const revision = repo.crossSeed.contentRevision(scope);
    return matches.map(match => {
      const source = "releaseId" in match ? { releaseId: match.releaseId } : { selectionCopyId: match.selectionCopyId };
      const offer = crossSeedOffer(repo, { scope, ...source });
      const rescan = "backfillId" in match ? match.backfillId : null;
      return matchOffer(repo,repo.crossSeed.attemptsForOffer(scope,offer.key,advertisedIdentity(offer.infoHash)),
        [scope.media,scope.targetId],offer.key,revision,match.origin,source.releaseId ?? offer.inboxId,rescan,
        operationId=>queueCrossSeed(repo,{operationId,scope,...source},match.origin,revision));
    });
  });
}
