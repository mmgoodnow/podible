import type { z } from "zod";
import type { BooksRepo } from "../repo";
import { reusePolicy, type ReuseDemand } from "./reuse-policy";
import { selectedCopyOffer } from "./selected-copies";
import { releaseOfferFromResult } from "./release-offer";
import {
  crossSeedCommandSchema, seedCommandHash, selectedSeedCommandSchema,
  type CrossSeedScope, type CrossSeedCommand, type CrossSeedOrigin, type CrossSeedReceipt, type SeedCommand, type SeedReceipt, type SelectedSeedReceipt,
} from "./cross-seed-state";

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

// Both entry points hold the transaction across lookup, admission and persistence.
function enqueue<C extends SeedCommand>(
  repo: Pick<ReuseQueue, "crossSeed">, command: C, previous: SeedReceipt<C> | null,
  admit: () => Omit<SeedReceipt, "command" | "commandHash" | "createdAt">,
): SeedReceipt<C> {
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
  const receipt = { ...admit(), command, commandHash, createdAt: new Date().toISOString() };
  repo.crossSeed.saveReceipt(receipt);
  return receipt;
}

export function queueCrossSeed(repo: ReuseQueue, raw: z.input<typeof crossSeedCommandSchema>,
  origin?: CrossSeedOrigin, inventoryRevision?: string): CrossSeedReceipt {
  const command = crossSeedCommandSchema.parse(raw);
  return repo.transaction(() => enqueue(repo, command, repo.crossSeed.receipt(command.operationId), () => {
    assertCrossSeedDemand(repo, command.scope);
    const offer = crossSeedOffer(repo, command);
    const job = repo.createJob({ type: "torrent_reuse", payload: { operationId: command.operationId },
      idempotencyKey: `torrent-reuse:${command.operationId}`, maxAttempts: 3 });
    const advertisedHash = offer.infoHash && /^[a-f0-9]{40}$/i.test(offer.infoHash) ? offer.infoHash.toLowerCase() : undefined;
    return { jobId: job.id, offerKey: offer.key, inventoryRevision, advertisedHash,
      ...(offer.inboxId ? { feedReleaseId: offer.inboxId } : {}),
      origin: origin ?? (command.selectionCopyId ? "acquisition-search" : "manual") };
  }));
}

export function queueSelectedSeed(repo: BooksRepo, jobId: number, acquisitionId: string, rankingId:string,
  selected:import("./item-family").Selection,
  retained?:ReturnType<typeof import("./reuse-items").itemSeedEvidence>): SelectedSeedReceipt {
  return repo.transaction(() => {
    const {release:{id:offerKey},transfer:{id:transferId,nativeId:advertisedHash}} = selected;
    const matches = retained?.filter(({offer})=>Bun.deepEquals(offer,selected,true));
    if (matches && matches.length!==1) throw Error("Unknown or ambiguous seed source");
    const source = matches?.[0]?.source;
    const previous = repo.crossSeed.selectedReceipt(jobId, transferId);
    const pinned = selectedSeedCommandSchema.parse({
      operationId: previous?.command.operationId ?? crypto.randomUUID(), acquisitionId, transferId, offerKey, advertisedHash,
      source,
      policy: {version:2,minimumReuseRatio:1,maximumExtraBytes:0},
    });
    const receipt = enqueue(repo, pinned, previous, () => {
      repo.crossSeed.assertSelectedReservation(jobId,acquisitionId,rankingId,transferId,advertisedHash);
      const feedReleaseId = source && "releaseId" in source ? source.releaseId : undefined;
      return {jobId,offerKey,advertisedHash,feedReleaseId,origin:feedReleaseId ? "rss" : "acquisition-search"};
    });
    return { ...receipt, offerKey, advertisedHash };
  });
}
