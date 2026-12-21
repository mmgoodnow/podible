import type { SelectionStore } from "@podible/lifecycle/selections";
import { formatJobs } from "@podible/application/formats";
import type { JobStatus } from "../app-types";
import type { SyncTransactionCallback } from "../db-transaction";
import type { ReleaseInboxRepo } from "./release-inbox";
import type { z } from "zod";
import { canReuse, reusePolicy, type ReuseDemand } from "./reuse-policy";
import { familyByStorage, type FamilyRegistration } from "./formats";
import { selectedCopyOffer, selectedCopyId } from "./selected-copies";
import { releaseOfferFromResult } from "./release-offer";
import { retainedRelease } from "./release-retrieval";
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
export type SeedAdmission = Attempts & Enqueue;
type ScopeEvidence = ReuseDemand & ReuseOffers & {
  crossSeed: Pick<CrossSeedRepo, "contentRevision" | "receipt" | "hasFiles" | "attemptsForOffer">;
};
type MatchQueue = ScopeEvidence & SeedAdmission & {
  transaction<T>(action: SyncTransactionCallback<T>): T;
};

export type ReuseQueue = MatchQueue & {
  selections: Pick<SelectionStore, "keys" | "remember" | "forSource">;
};

export function scopeRegistration(scope: Pick<CrossSeedScope, "media">, registrations?: readonly FamilyRegistration[]) {
  const binding = familyByStorage(formatJobs[scope.media].rootId, registrations);
  if (!binding.formats.some(format => format === scope.media)) throw Error("Mismatched reuse format");
  return binding;
}

export function assertCrossSeedDemand(repo: ReuseDemand, scope: CrossSeedScope) {
  scopeRegistration(scope);
  const problem = reusePolicy[scope.media].demandProblem(repo, scope.targetId);
  if (problem) throw new Error(problem);
}

export function crossSeedOffer(repo: ReuseOffers, command: Pick<CrossSeedCommand, "scope" | "releaseId" | "selectionCopyId">) {
  const { scope, selectionCopyId, releaseId } = command;
  const copy = selectionCopyId ? selectedCopyOffer(repo, scope, selectionCopyId) : undefined;
  if (copy && !copy.inboxId) return copy;
  const id = copy ? copy.inboxId : releaseId;
  if (!id) throw new Error("Missing reuse candidate");
  const entry = repo.releaseInbox.entries([id])[0];
  if (!entry || entry.result.mediaType !== scope.media) throw new Error("Reuse release is not a retained result for this media type");
  const current = releaseOfferFromResult(entry.result);
  return copy ? retainedRelease(copy, current) : current;
}

export function queueCrossSeed(repo: MatchQueue, raw: z.input<typeof crossSeedCommandSchema>,
  origin?: CrossSeedOrigin, inventoryRevision?: string): CrossSeedReceipt {
  const command = crossSeedCommandSchema.parse(raw);
  scopeRegistration(command.scope);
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
  const advertisedHash = advertisedIdentity(infoHash);
  const {operationId} = command;
  const job = repo.createJob({type:"torrent_reuse",payload:{operationId},idempotencyKey:"torrent-reuse:"+operationId,maxAttempts:3});
  const receipt = {...facts,advertisedHash,jobId:job.id,command,commandHash,createdAt:new Date().toISOString()};
  repo.crossSeed.saveReceipt(receipt);
  return receipt;
}

// Evidence readers may encode existing wire commands and read scoped history.
// They cannot schedule jobs, register transfers or change a prior receipt.
export type SeedBatch<C extends SeedCommand = SeedCommand> = {
  target: [string, string | number];
  revision: string;
  attempts(key: string, hash?: string): SeedReceipt<C>[];
  receipt(id: string): SeedReceipt<C> | null;
  offers: {
    key: string;
    infoHash?: string | null;
    origin: CrossSeedOrigin;
    feedReleaseId?: number;
    rescan?: string;
    command(operationId: string): C;
  }[];
};

// Resolve attempts inside the write transaction, one at a time. A later alias
// in this very batch must see the receipt from the preceding offer.
export function admitSeeds<C extends SeedCommand>(repo: SeedAdmission, batch: SeedBatch<C> | null) {
  if (!batch) return [];
  const { target, revision } = batch;
  return batch.offers.map(({ key, infoHash, origin, feedReleaseId, rescan, command }) => {
    const id = selectedCopyId(JSON.stringify([...target, key, revision, rescan ?? null]));
    const attempts = batch.attempts(key, advertisedIdentity(infoHash));
    const previous = attempts.find(row => {
      const registration = repo.crossSeed.optimisticRegistration(row.command.operationId);
      return (registration && registration.status !== "removed") || repo.crossSeed.hasRegistration(row) ||
        ["queued", "running"].includes(repo.getJobStatus(row.jobId) ?? "");
    }) ?? attempts.find(row => row.command.operationId === id || (!rescan && row.inventoryRevision === revision));
    if (!previous) {
      const receipt = enqueueSeed(repo, command(id), batch.receipt(id), () => ({
        offerKey: key, infoHash, origin, inventoryRevision: revision, feedReleaseId,
      }));
      return { receipt, queued: true };
    }
    const origins = previous.origins ?? (previous.origin ? [previous.origin] : []);
    const link = feedReleaseId && !previous.feedReleaseId && previous.origin === "acquisition-search";
    if (link || !origins.includes(origin)) {
      const receipt = { ...previous, ...link && { feedReleaseId }, origins: [...new Set([...origins, origin])] };
      repo.crossSeed.saveReceipt(receipt);
      return { receipt, queued: false };
    }
    return { receipt: previous, queued: false };
  });
}

const advertisedIdentity = (hash?: string | null) => hash && /^[a-f0-9]{40}$/i.test(hash) ? hash.toLowerCase() : undefined;

type Match = { selectionCopyId: string; origin: "acquisition-search" }
  | { releaseId: number; origin: "rss" | "autobrr" }
  | { releaseId: number; origin: "backfill-history" | "backfill-search"; backfillId: string };

export function scopeSeedEvidence(repo: ScopeEvidence, binding: FamilyRegistration,
  scope: CrossSeedScope, matches: Match[]): SeedBatch<CrossSeedCommand> | null {
  scopeRegistration(scope, [binding]);
  if (!matches.length || !canReuse(repo, scope)) return null;
  return {
    target: [scope.media, scope.targetId],
    revision: repo.crossSeed.contentRevision(scope),
    attempts: (key, hash) => repo.crossSeed.attemptsForOffer(scope, key, hash),
    receipt: id => repo.crossSeed.receipt(id),
    offers: matches.map(match => {
      const source = "releaseId" in match ? { releaseId: match.releaseId } : { selectionCopyId: match.selectionCopyId };
      const offer = crossSeedOffer(repo, { scope, ...source });
      return {
        key: offer.key, infoHash: offer.infoHash, origin: match.origin, feedReleaseId: source.releaseId ?? offer.inboxId,
        rescan: "backfillId" in match ? match.backfillId : undefined,
        command: operationId => crossSeedCommandSchema.parse({ operationId, scope, ...source }),
      };
    }),
  };
}

export function queueMatchedReuse(repo: MatchQueue, scope: CrossSeedScope, matches: Match[]) {
  const binding = scopeRegistration(scope);
  return repo.transaction(() => admitSeeds(repo, scopeSeedEvidence(repo, binding, scope, matches)));
}
