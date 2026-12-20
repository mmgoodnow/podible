import type { Access } from "../runtime/store-ports";
import { resolveReleaseIndexes } from "@podible/engine/rules";
import { enqueueSeed, matchOffer } from "./seed-queue";
import type { SeedCommand } from "./cross-seed-state";
import { z } from "zod";
import { familyFor, type ItemServices } from "./item-family";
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
const pendingFeed = itemFeed.extend({pending:z.string().min(1).array().min(1)});
const source = z.union([itemFeed,itemCopies]);
type Source = z.infer<typeof source>;
type Copies = Access<"itemJobs" | "selections">;
type Evidence = Copies & Access<"releaseInbox">;
type FeedAdmission = Evidence & Access<"transaction" | "jobDedupeKey" | "crossSeed" | "createJob">;
type SeedAdmission = Access<"crossSeed" | "getJobStatus" | "createJob">;

type Admission = Evidence & SeedAdmission;
const itemCopyScope = (family:string,workId:string)=>JSON.stringify([family,workId]);
const retained = (offer:z.infer<typeof locator>) => ({
  key:offer.release.id,provider:offer.release.provider,infoHash:offer.transfer.nativeId,locator:offer,
});

export function saveItemCopies(repo: Copies, scope:ItemScope, id:string, selected:Selection, copies:Selection[]) {
  const workId = opaque.parse(scope.workId);
  const media = itemCopyScope(repo.itemJobs.family(workId),workId);
  repo.selections.remember({media,targetId:workId},id,retained(locator.parse(selected)),copies.map(copy=>retained(locator.parse(copy))));
}

export function approvedItemSource(repo: Copies,workId:string,acquisitionId:string,selectedKey:string) {
  const group = repo.selections.get(itemCopyScope(repo.itemJobs.family(workId),workId),acquisitionId,selectedKey);
  if (group?.copies.length) return {workId,acquisitionId,selectedKey,digest:reuseDigest(group)};
}

// Host ingress, never an RPC accepting user-provided download metadata.
function retainFeed(repo: Access<"itemJobs" | "releaseInbox">, services:ItemServices, workId:string, offers:Selection[]) {
  const family = familyFor(services.families,repo.itemJobs.family(workId)).family;
  const releaseIds = offers.map(value=>{
    const entry = feedEntry.parse({workId,offer:value});
    if (entry.offer.transfer.clientId!==services.client?.id) throw Error("Foreign seed client");
    return repo.releaseInbox.retainItemOffer(family,entry.offer.release.provider,entry.offer.release.id,JSON.stringify(entry));
  });
  return itemFeed.parse({family,workId,releaseIds:[...new Set(releaseIds)].sort((a,b)=>a-b)});
}

type Intake = {workId:string;offers:Selection[];expectedFamily?:string};
type Wake = {jobId:number;batch:z.infer<typeof pendingFeed>};

function dispatchRecent(repo: FeedAdmission,services:ItemServices,input:Intake|Wake) {
  return repo.transaction(()=>{
    const wake = "batch" in input ? input.batch : undefined;
    if ("batch" in input && repo.jobDedupeKey(input.jobId)!=="pending-feed:"+reuseDigest(input.batch))
      throw Error("Changed pending feed");
    const workId = "batch" in input ? input.batch.workId : input.workId;
    const missing = repo.itemJobs.feedRequests(workId,wake?.pending);
    const owner = !wake && repo.crossSeed.reuseOwner(workId);
    if (!owner && !missing.length) return;
    const payload = "batch" in input
      ? {workId,family:input.batch.family,releaseIds:input.batch.releaseIds}
      : retainFeed(repo,services,workId,input.offers);
    const {family,releaseIds} = payload;
    if ("offers" in input && input.expectedFamily!==undefined && family!==input.expectedFamily)
      throw Error("Feed returned another catalog's work");
    if (wake) {
      familyFor(services.families,family);
      feedOffers(repo,services,payload);
    }
    const pending = repo.itemJobs.admitFeed(workId,missing,{family,releaseIds});
    if (wake) return {busy:pending.length>0};
    if (pending.length) repo.createJob({type:"torrent_reuse_feed",payload:{...payload,pending},
      idempotencyKey:"pending-feed:"+reuseDigest({...payload,pending})});
    if (owner) return {seed:repo.createJob({type:"torrent_reuse_feed",payload,idempotencyKey:"reuse-feed:"+reuseDigest(payload)})};
  });
}

export function ingestItemFeed(repo: FeedAdmission,services:ItemServices,workId:string,offers:Selection[],expectedFamily?:string) {
  if (offers.length) return dispatchRecent(repo,services,{workId,offers,expectedFamily})?.seed;
}

export function retryItemFeed(repo: FeedAdmission,services:ItemServices,jobId:number,raw:unknown) {
  return dispatchRecent(repo,services,{jobId,batch:pendingFeed.parse(raw)})?.busy;
}

export function feedOffers(repo: Evidence,services:ItemServices,input:z.infer<typeof itemFeed>) {
  return evidence(repo,itemFeed.parse(input)).map(({offer})=>{
    if (offer.transfer.clientId!==services.client.id) throw Error("Foreign feed client");
    return offer;
  });
}

function evidence(repo: Evidence, input:Source) {
  const family = repo.itemJobs.family(input.workId);
  if ("releaseIds" in input) {
    if (family!==input.family) throw Error("Changed feed family");
    return input.releaseIds.map(releaseId=>{
      const entry = feedEntry.parse(repo.releaseInbox.itemOffer(releaseId,family));
      if (entry.workId!==input.workId) throw Error("Foreign retained offer");
      return {offer:entry.offer,source:{releaseId}};
    });
  }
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

type Discovery = Pick<ItemServices,"families"> & {client?:{id:string};discover?:ItemServices["discover"]};
type Grant = Extract<SeedCommand,{grant:unknown}>["grant"];

export function inventory(repo: Access<"itemJobs">,services:Discovery,{requestId,userId}:Pick<Grant,"requestId"|"userId">) {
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

export function admitItemCopies(repo:Admission,input:Source,services?:ItemServices) {
  if (!services) throw Error("Missing registered family");
  const owner = "releaseIds" in input ? repo.crossSeed.reuseOwner(input.workId)
    : repo.crossSeed.reuseOwner(input.workId,"version:"+input.acquisitionId,input.selectedKey);
  if (owner) admit(repo,services,inventory(repo,services,owner),evidence(repo,input));
}

export async function discoverSeed(repo: SeedAdmission & Access<"itemJobs" | "transaction">,services:Discovery,requestId:string,userId:number) {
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

export function checkRetained(repo: Evidence,{source,grant,offer}:Extract<SeedCommand,{grant:unknown}>) {
  if (!source) return;
  const row = "releaseId" in source
    ? evidence(repo,{workId:grant.workId,family:grant.family,releaseIds:[source.releaseId]})[0]?.offer
    : repo.selections.copy(source.selectionCopyId);
  if (row && "scope" in row) {
    if (!("selectionCopyId" in source) || row.id!==source.selectionCopyId || row.scope.media!==itemCopyScope(grant.family,grant.workId) ||
        row.scope.targetId!==grant.workId || grant.version!=="version:"+row.acquisitionId ||
        !Bun.deepEquals(row.offer,retained(offer),true)) throw Error("Changed seed source");
    return;
  }
  if (!Bun.deepEquals(row,offer,true)) throw Error("Changed seed source");
}
