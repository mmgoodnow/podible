import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { SyncTransactionCallback } from "../db-transaction";
import type { SelectionStore } from "@podible/lifecycle/selections";
import type { ReleaseInboxRepo } from "./release-inbox";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import { admitSeeds, type SeedAdmission, type SeedBatch } from "./seed-queue";
import { familyByStorage, type FamilyRegistration } from "./formats";
import type { CrossSeedRepo, SeedCommand } from "./cross-seed-state";
import { z } from "zod";
import type { ItemFamily } from "./item-family";
import { feedSource, itemOffer, type Selection } from "@podible/application/item-command";
import { type ItemScope } from "@podible/engine/item";
import { reuseDigest } from "@podible/application/reuse-digest";
import { itemCopies } from "@podible/application/reuse-command";

const opaque = z.string().min(1).max(512).regex(/^[a-zA-Z0-9_.:-]+$/);
const locator = itemOffer.superRefine(({release,transfer},ctx)=>{
  if (![release.id,release.externalId,release.provider,transfer.id,transfer.clientId].every(id=>opaque.safeParse(id).success) ||
      !/^[a-f0-9]{40}$/.test(transfer.nativeId)) ctx.addIssue({code:"custom",message:"Expected opaque seed locator"});
});
const feedEntry = z.strictObject({workId:opaque,offer:locator});
export const itemFeed = feedSource.extend({family:opaque,workId:opaque});
export const workBatch = itemFeed.extend({itemIds:z.string().min(1).array().min(1)});
export const workMatchKey = (batch:z.infer<typeof workBatch> | z.infer<typeof itemFeed>) =>
  ("itemIds" in batch ? "rss-match:" : "reuse-feed:") + reuseDigest(batch);
type Source = z.infer<typeof itemCopies>;
type Transaction = { transaction<T>(fn: SyncTransactionCallback<T>): T };
type Work = { itemJobs: Pick<ItemJobs, "family"> };
type Copies<K extends keyof SelectionStore> = Work & { selections: Pick<SelectionStore, K> };
type Retained = Work & { releaseInbox: Pick<ReleaseInboxRepo, "itemOffer"> };
type Evidence = Copies<"get">;
type FeedOwner = { crossSeed: Pick<CrossSeedRepo, "reuseOwner"> };
type Intake = Transaction & FeedOwner & {
  itemJobs: Pick<ItemJobs, "feedRequests" | "family">;
  releaseInbox: Pick<ReleaseInboxRepo, "retainItemOffer">;
  createJob(input: {type: "torrent_reuse_feed"; payload: z.infer<typeof itemFeed> | z.infer<typeof workBatch>;
    idempotencyKey: string; maxAttempts: number}): {id: number};
};
type FeedClient = { registrations: readonly FamilyRegistration[]; client: { id: string } };
type History = {
  crossSeed: Pick<CrossSeedRepo, "attemptsForOffer" | "seedReceipt">;
};
type Ownership = Work & { itemJobs: Pick<ItemJobs, "owned" | "seedScope"> };
type ItemEvidence = Ownership & FeedOwner & History;
const itemCopyScope = (family:string,workId:string)=>JSON.stringify([family,workId]);
const retained = (offer:z.infer<typeof locator>) => ({
  key:offer.release.id,provider:offer.release.provider,infoHash:offer.transfer.nativeId,locator:offer,
});

export function saveItemCopies(repo: Copies<"remember">, scope:ItemScope, id:string, selected:Selection, copies:Selection[]) {
  const workId = opaque.parse(scope.workId);
  const media = itemCopyScope(repo.itemJobs.family(workId),workId);
  repo.selections.remember({media,targetId:workId},id,retained(locator.parse(selected)),copies.map(copy=>retained(locator.parse(copy))));
}

export function approvedItemSource(repo: Copies<"get">,workId:string,acquisitionId:string,selectedKey:string) {
  const group = repo.selections.get(itemCopyScope(repo.itemJobs.family(workId),workId),acquisitionId,selectedKey);
  if (group?.copies.length) return {workId,acquisitionId,selectedKey,digest:reuseDigest(group)};
}

// A raw title is evidence only for an unambiguous registered catalog work.
export function identifyWorks(rows: ReturnType<ReleaseInboxRepo["feedWorks"]>, catalog: ItemFamily["sources"]) {
  const normalize = (title: string) => title.normalize("NFC").trim().toLowerCase();
  const byTitle = new Map<string, string | null>();
  for (const {workId, itemId} of rows) {
    const display = catalog.display(workId, itemId);
    if (!display) continue;
    const title = normalize(display.title);
    if (title) byTitle.set(title, byTitle.has(title) ? null : workId);
  }
  return (title: string) => byTitle.get(normalize(title)) ?? null;
}

// Host ingress, never an RPC accepting user-provided download metadata.
export function enqueueItemMatches(repo: Intake, services: FeedClient, workId: string | null, offers: Selection[],
  capture?: {family: string; now: string}) {
  if (!offers.length) return;
  return repo.transaction(() => {
    const missing = workId === null ? [] : repo.itemJobs.feedRequests(workId);
    const owner = workId !== null && repo.crossSeed.reuseOwner(workId);
    if (!capture && !owner && !missing.length) return;
    const storage = workId === null ? capture?.family : repo.itemJobs.family(opaque.parse(workId));
    if (!storage) throw Error("Missing feed family");
    const binding = familyByStorage(storage, services.registrations);
    if (binding.adapter !== "ordered" || (capture && capture.family !== storage))
      throw Error("Unsupported work feed codec");
    const family = binding.family;
    const now = capture?.now ?? new Date().toISOString();
    const ids = new Set<number>();
    for (const value of offers) {
      const offer = locator.parse(value);
      if (offer.transfer.clientId !== services.client.id) throw Error("Foreign seed client");
      const row = repo.releaseInbox.retainItemOffer(family, services.client.id, offer.release.provider,
        offer.release.id, JSON.stringify({workId, offer}), now);
      if (!capture || row.inserted) ids.add(row.id);
    }
    if (!ids.size || (!owner && !missing.length)) return;
    const payload = itemFeed.parse({family, workId, releaseIds: [...ids].sort((a,b) => a-b)});
    const itemIds = missing.flatMap(row=>row.ids).sort();
    const batch = itemIds.length ? workBatch.parse({...payload,itemIds}) : null;
    const match = batch && repo.createJob({type:binding.jobs.feed,payload:batch,
      idempotencyKey:workMatchKey(batch),maxAttempts:3});
    if (owner) return repo.createJob({type:binding.jobs.feed, payload,
      idempotencyKey:workMatchKey(payload),maxAttempts:3});
    return match;
  });
}

export function feedOffers(repo: Retained, services: Pick<FeedClient, "client">, input: z.infer<typeof itemFeed>) {
  return workFeedEntries(repo, services, input).map(({offer})=>offer);
}

export function workFeedEntries(repo: Retained, services: Pick<FeedClient, "client">, input: z.infer<typeof itemFeed>) {
  return retainedOffers(repo, itemFeed.parse(input)).map(entry=>{
    const {offer} = entry;
    if (offer.transfer.clientId!==services.client.id) throw Error("Foreign feed client");
    return entry;
  });
}

function retainedOffers(repo: Retained, input: z.infer<typeof itemFeed>) {
  const family = repo.itemJobs.family(input.workId);
  if (family!==input.family) throw Error("Changed feed family");
  return input.releaseIds.map(releaseId=>{
    const entry = feedEntry.parse(repo.releaseInbox.itemOffer(releaseId,family));
    if (entry.workId!==input.workId) throw Error("Foreign retained offer");
    return {...entry,source:{releaseId}};
  });
}

function evidence(repo: Evidence, input:Source) {
  const family = repo.itemJobs.family(input.workId);
  const group = repo.selections.get(itemCopyScope(family,input.workId),input.acquisitionId,input.selectedKey);
  if (!group?.copies.length || reuseDigest(group)!==input.digest) throw Error("Missing or changed selected copies");
  return group.copies.map(copy=>{
    const offer = locator.parse(copy.offer.locator);
    if (copy.scope.targetId!==input.workId || copy.acquisitionId!==input.acquisitionId ||
      copy.selectedOfferKey!==input.selectedKey || offer.release.id!==copy.offer.key ||
      offer.transfer.nativeId!==copy.offer.infoHash || offer.release.provider!==copy.offer.provider)
      throw Error("Changed selected copy");
    return {offer,source:{selectionCopyId:copy.id}};
  });
}

export function seedListings(sources: ItemFamily["sources"]) {
  return { family: sources.family, listings: sources.listings.bind(sources) };
}

type Discovery = {
  registrations: readonly FamilyRegistration[];
  sources: ReturnType<typeof seedListings>;
  client?: { id: string };
  discover?(scope: ItemScope): Promise<Selection[]>;
};
type Grant = Extract<SeedCommand,{grant:unknown}>["grant"];
type Owner = Pick<Grant, "requestId" | "userId">;

export function registeredInventory(repo: Ownership, services: Discovery, {requestId,userId}: Owner) {
  const {workId} = repo.itemJobs.owned(requestId,userId);
  const binding = familyByStorage(repo.itemJobs.family(workId), services.registrations);
  if (binding.adapter !== "ordered" || !services.client?.id) throw Error("Missing registered family");
  const {family, policy, formats} = binding;
  if (services.sources.family !== family) throw Error("Mismatched catalog binding");
  const scope = repo.itemJobs.seedScope(requestId,userId,policy.position?.bind(policy));
  if (scope.workId !== workId || scope.items.some(item => !formats.includes(item.format)))
    throw Error("Changed seed inventory");
  const grant = {requestId,userId,workId,family,version:scope.items[0]!.active!,revision:reuseDigest(scope)};
  return {grant,scope,rank:policy.rank.bind(policy),listings:services.sources.listings};
}

export function approvedOffers({scope,rank,listings:observe}:ReturnType<typeof registeredInventory>,offers:Selection[]) {
  const listings = Object.freeze(offers.map(row=>Object.freeze(row.release)));
  const claimed = new Set<number>();
  return rank(scope,listings,observe(listings)).map(group=>{
    const parts = resolveReleaseIndexes(offers,group,claimed);
    if (parts.length!==1) throw Error("Reuse requires one exact registration");
    return parts[0]!;
  });
}

type Row = {offer:Selection;source?:{releaseId:number}|{selectionCopyId:string}};

function itemSeedEvidence(repo: History, services: Discovery, snapshot: ReturnType<typeof registeredInventory>,
  rows: Row[], limit?: number): SeedBatch {
  const { grant } = snapshot;
  const ranked = approvedOffers(snapshot, rows.map(row => row.offer));
  return {
    target: [grant.family, grant.workId], revision: grant.revision,
    attempts: (key, hash) => repo.crossSeed.attemptsForOffer(grant, key, hash),
    receipt: id => repo.crossSeed.seedReceipt(id),
    offers: ranked.slice(0, limit).map(offer => {
      const { transfer, release } = locator.parse(offer);
      if (transfer.clientId !== services.client?.id) throw Error("Foreign seed client");
      const matches = rows.filter(row => Bun.deepEquals(row.offer, offer, true));
      if (matches.length !== 1) throw Error("Ambiguous seed source");
      const source = matches[0]!.source;
      const feedReleaseId = source && "releaseId" in source ? source.releaseId : undefined;
      return {
        key: release.id, infoHash: transfer.nativeId, feedReleaseId, origin: feedReleaseId ? "rss" : "acquisition-search",
        command: operationId => ({ operationId, grant, offer, source,
          policy: { version: 2, minimumReuseRatio: 1, maximumExtraBytes: 0 } }),
      };
    }),
  };
}

export function admitFeedCopies(repo: ItemEvidence & SeedAdmission & Retained, input: z.infer<typeof itemFeed>, services: Discovery) {
  const binding = familyByStorage(repo.itemJobs.family(input.workId), services.registrations);
  if (binding.family !== input.family) throw Error("Changed feed family");
  if (services.sources.family !== binding.family) throw Error("Mismatched catalog binding");
  const owner = repo.crossSeed.reuseOwner(input.workId);
  if (!owner) return;
  const snapshot = registeredInventory(repo, services, owner);
  admitSeeds(repo, itemSeedEvidence(repo, services, snapshot, retainedOffers(repo, input)));
}

export function selectedItemEvidence(repo: ItemEvidence & Evidence, input: Source, services: Discovery) {
  const owner = repo.crossSeed.reuseOwner(input.workId,"version:"+input.acquisitionId,input.selectedKey);
  if (!owner) return null;
  return itemSeedEvidence(repo, services, registeredInventory(repo, services, owner), evidence(repo, input));
}

export async function discoverSeed(repo: SeedAdmission & History & Ownership & Transaction,services:Discovery,requestId:string,userId:number) {
  const snapshot = registeredInventory(repo,services,{requestId,userId});
  if (!services.discover) throw Error("Missing seed discovery");
  const offers = await services.discover(snapshot.scope);
  return repo.transaction(()=>{
    const current = registeredInventory(repo,services,{requestId,userId});
    if (!Bun.deepEquals(current.grant,snapshot.grant,true)) throw Error("Changed seed inventory");
    const rows = offers.map(({release,transfer})=>({offer:locator.parse({release,transfer})}));
    const [result] = admitSeeds(repo, itemSeedEvidence(repo, services, current, rows, 1));
    return { requestId, jobId: result?.receipt.jobId ?? null };
  });
}

export function checkRetained(repo: Retained & Copies<"copy">,{source,grant,offer}:Extract<SeedCommand,{grant:unknown}>) {
  if (!source) return;
  const row = "releaseId" in source
    ? retainedOffers(repo,{workId:grant.workId,family:grant.family,releaseIds:[source.releaseId]})[0]?.offer
    : repo.selections.copy(source.selectionCopyId);
  if (row && "scope" in row) {
    if (!("selectionCopyId" in source) || row.id!==source.selectionCopyId || row.scope.media!==itemCopyScope(grant.family,grant.workId) ||
        row.scope.targetId!==grant.workId || grant.version!=="version:"+row.acquisitionId ||
        !Bun.deepEquals(row.offer,retained(offer),true)) throw Error("Changed seed source");
    return;
  }
  if (!Bun.deepEquals(row,offer,true)) throw Error("Changed seed source");
}
