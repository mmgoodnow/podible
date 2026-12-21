import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { SyncTransactionCallback } from "../db-transaction";
import type { SelectionStore } from "@podible/lifecycle/selections";
import type { ReleaseInboxRepo } from "./release-inbox";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import { enqueueSeed, matchOffer } from "./seed-queue";
import type { CrossSeedRepo, SeedCommand } from "./cross-seed-state";
import { z } from "zod";
import { familyFor, type ItemFamily } from "./item-family";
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
export const pendingFeed = itemFeed.extend({pending:z.string().min(1).array().min(1)});
type Source = z.infer<typeof itemCopies>;
type Transaction = { transaction<T>(fn: SyncTransactionCallback<T>): T };
type Work = { itemJobs: Pick<ItemJobs, "family"> };
type Copies<K extends keyof SelectionStore> = Work & { selections: Pick<SelectionStore, K> };
type Retained = Work & { releaseInbox: Pick<ReleaseInboxRepo, "itemOffer"> };
type Evidence = Copies<"get">;
type FeedOwner = { crossSeed: Pick<CrossSeedRepo, "reuseOwner"> };
type Missing = Work & { itemJobs: Pick<ItemJobs, "feedRequests" | "admitFeed"> };
type Intake = Transaction & Missing & FeedOwner & {
  releaseInbox: Pick<ReleaseInboxRepo, "retainItemOffer">;
  createJob(input: {type: "torrent_reuse_feed"; payload: z.infer<typeof itemFeed> | z.infer<typeof pendingFeed>; idempotencyKey: string}): {id: number};
};
type FeedClient = { families: readonly { family: string }[]; client: { id: string } };
type SeedAdmission = Parameters<typeof enqueueSeed>[0] & Parameters<typeof matchOffer>[0] & {
  crossSeed: Pick<CrossSeedRepo, "attemptsForOffer" | "seedReceipt">;
};
type Ownership = Work & { itemJobs: Pick<ItemJobs, "owned" | "seedScope"> };
type Admission = Ownership & FeedOwner & SeedAdmission;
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

// Host ingress, never an RPC accepting user-provided download metadata.
function retainFeed(repo: Pick<Intake, "itemJobs" | "releaseInbox">, services:FeedClient, workId:string, offers:Selection[]) {
  const family = familyFor(services.families,repo.itemJobs.family(workId)).family;
  const releaseIds = offers.map(value=>{
    const entry = feedEntry.parse({workId,offer:value});
    if (entry.offer.transfer.clientId!==services.client?.id) throw Error("Foreign seed client");
    return repo.releaseInbox.retainItemOffer(family,entry.offer.release.provider,entry.offer.release.id,JSON.stringify(entry));
  });
  return itemFeed.parse({family,workId,releaseIds:[...new Set(releaseIds)].sort((a,b)=>a-b)});
}

export function ingestItemFeed(repo: Intake, services: FeedClient, workId: string, offers: Selection[], expectedFamily?: string) {
  if (!offers.length) return;
  return repo.transaction(() => {
    const missing = repo.itemJobs.feedRequests(workId);
    const owner = repo.crossSeed.reuseOwner(workId);
    if (!owner && !missing.length) return;
    const payload = retainFeed(repo, services, workId, offers);
    const {family, releaseIds} = payload;
    if (expectedFamily !== undefined && family !== expectedFamily)
      throw Error("Feed returned another catalog's work");
    const pending = repo.itemJobs.admitFeed(workId, missing, {family, releaseIds});
    if (pending.length) repo.createJob({type:"torrent_reuse_feed", payload:{...payload,pending},
      idempotencyKey:"pending-feed:"+reuseDigest({...payload,pending})});
    if (owner) return repo.createJob({type:"torrent_reuse_feed", payload, idempotencyKey:"reuse-feed:"+reuseDigest(payload)});
  });
}

export function retryItemFeed(repo: Missing & Retained, services: FeedClient, dedupeKey: string | null, batch: z.infer<typeof pendingFeed>) {
  if (dedupeKey !== "pending-feed:" + reuseDigest(batch)) throw Error("Changed pending feed");
  const {workId, family, releaseIds} = batch;
  const missing = repo.itemJobs.feedRequests(workId, batch.pending);
  if (!missing.length) return false;
  familyFor(services.families, family);
  feedOffers(repo, services, {workId, family, releaseIds});
  return repo.itemJobs.admitFeed(workId, missing, {family, releaseIds}).length > 0;
}

export function feedOffers(repo: Retained, services: Pick<FeedClient, "client">, input: z.infer<typeof itemFeed>) {
  return retainedOffers(repo, itemFeed.parse(input)).map(({offer})=>{
    if (offer.transfer.clientId!==services.client.id) throw Error("Foreign feed client");
    return offer;
  });
}

function retainedOffers(repo: Retained, input: z.infer<typeof itemFeed>) {
  const family = repo.itemJobs.family(input.workId);
  if (family!==input.family) throw Error("Changed feed family");
  return input.releaseIds.map(releaseId=>{
    const entry = feedEntry.parse(repo.releaseInbox.itemOffer(releaseId,family));
    if (entry.workId!==input.workId) throw Error("Foreign retained offer");
    return {offer:entry.offer,source:{releaseId}};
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

type Ranking = Pick<ItemFamily, "family" | "rank" | "position"> & { sources: Pick<ItemFamily["sources"], "listings"> };
type Discovery = {families: readonly Ranking[]; client?:{id:string}; discover?(scope: ItemScope): Promise<Selection[]>};
type Grant = Extract<SeedCommand,{grant:unknown}>["grant"];

export function inventory(repo: Ownership,services:Discovery,{requestId,userId}:Pick<Grant,"requestId"|"userId">) {
  const {workId} = repo.itemJobs.owned(requestId,userId);
  const family = familyFor(services.families,repo.itemJobs.family(workId));
  const scope = repo.itemJobs.seedScope(requestId,userId,family.position);
  const grant = {requestId,userId,workId,family:family.family,version:scope.items[0]!.active!,revision:reuseDigest(scope)};
  return {grant,scope,family};
}

export function approvedOffers({scope,family}:ReturnType<typeof inventory>,offers:Selection[]) {
  const listings = Object.freeze(offers.map(row=>Object.freeze(row.release)));
  const claimed = new Set<number>();
  return family.rank(scope,listings,family.sources.listings(listings)).map(group=>{
    const parts = resolveReleaseIndexes(offers,group,claimed);
    if (parts.length!==1) throw Error("Reuse requires one exact registration");
    return parts[0]!;
  });
}

type Row = {offer:Selection;source?:{releaseId:number}|{selectionCopyId:string}};
function admit(repo: SeedAdmission,services:Discovery,snapshot:ReturnType<typeof inventory>,rows:Row[],limit?:number) {
  const {grant} = snapshot;
  const ranked = approvedOffers(snapshot,rows.map(row=>row.offer));
  return ranked.slice(0,limit).map(offer=>{
    const {transfer,release} = locator.parse(offer);
    if (transfer.clientId!==services.client?.id) throw Error("Foreign seed client");
    const matches = rows.filter(row=>Bun.deepEquals(row.offer,offer,true));
    if (matches.length!==1) throw Error("Ambiguous seed source");
    const source = matches[0]!.source;
    const feedReleaseId = source && "releaseId" in source ? source.releaseId : undefined;
    const origin = feedReleaseId ? "rss" : "acquisition-search";
    return matchOffer(repo,repo.crossSeed.attemptsForOffer(grant,release.id,transfer.nativeId),
      [grant.family,grant.workId],release.id,grant.revision,origin,feedReleaseId,null,operationId=>
        enqueueSeed(repo,{operationId,grant,offer,source,policy:{version:2,minimumReuseRatio:1,maximumExtraBytes:0}},
          repo.crossSeed.seedReceipt(operationId),()=>({offerKey:release.id,infoHash:transfer.nativeId,
            inventoryRevision:grant.revision,feedReleaseId,origin}))).receipt.jobId;
  });
}

export function admitFeedCopies(repo: Admission & Retained, input: z.infer<typeof itemFeed>, services: Discovery) {
  familyFor(services.families,input.family);
  const owner = repo.crossSeed.reuseOwner(input.workId);
  if (owner) admit(repo,services,inventory(repo,services,owner),retainedOffers(repo,input));
}

export function admitItemCopies(repo:Admission & Evidence,input:Source,services?:Discovery) {
  if (!services) throw Error("Missing registered family");
  const owner = repo.crossSeed.reuseOwner(input.workId,"version:"+input.acquisitionId,input.selectedKey);
  if (owner) admit(repo,services,inventory(repo,services,owner),evidence(repo,input));
}

export async function discoverSeed(repo: SeedAdmission & Ownership & Transaction,services:Discovery,requestId:string,userId:number) {
  const snapshot = inventory(repo,services,{requestId,userId});
  if (!services.discover) throw Error("Missing seed discovery");
  const offers = await services.discover(snapshot.scope);
  return repo.transaction(()=>{
    const current = inventory(repo,services,{requestId,userId});
    if (!Bun.deepEquals(current.grant,snapshot.grant,true)) throw Error("Changed seed inventory");
    const rows = offers.map(({release,transfer})=>({offer:locator.parse({release,transfer})}));
    return {requestId,jobId:admit(repo,services,current,rows,1)[0] ?? null};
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
