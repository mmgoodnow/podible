import { z } from "zod";
import type { BooksRepo } from "../repo";
import { familyFor, itemOffer, type ItemServices, type ItemScope, type Selection } from "./item-family";
import { reuseDigest } from "./reuse-plan";
import { itemCopies } from "./reuse-command";

const opaque = z.string().min(1).max(512).regex(/^[a-zA-Z0-9_.:-]+$/);
const locator = itemOffer.superRefine(({release,transfer},ctx)=>{
  if (![release.id,release.externalId,release.provider,transfer.id,transfer.clientId].every(id=>opaque.safeParse(id).success) ||
      !/^[a-f0-9]{40}$/.test(transfer.nativeId)) ctx.addIssue({code:"custom",message:"Expected opaque seed locator"});
});
const feedEntry = z.strictObject({workId:opaque,offer:locator});
export const itemFeed = z.strictObject({family:opaque,workId:opaque,releaseIds:z.array(z.number().int().positive()).min(1).max(2000)});
const source = z.union([itemFeed,itemCopies]);
const binding = z.strictObject({requestId:z.string(),version:z.string(),source,digest:z.string()});
type Source = z.infer<typeof source>;
type Admission = Pick<BooksRepo,"transaction"|"admit"|"itemJobs"|"crossSeed"|"selections"|"releaseInbox">;
const itemCopyScope = (family:string,workId:string)=>JSON.stringify([family,workId]);
const retained = (offer:z.infer<typeof locator>) => ({
  key:offer.release.id,provider:offer.release.provider,infoHash:offer.transfer.nativeId,locator:offer,
});

export function saveItemCopies(repo:BooksRepo, scope:ItemScope, id:string, selected:Selection, copies:Selection[]) {
  const workId = opaque.parse(scope.workId);
  const media = itemCopyScope(repo.itemJobs.family(workId),workId);
  repo.selections.remember({media,targetId:workId},id,retained(locator.parse(selected)),copies.map(copy=>retained(locator.parse(copy))));
}

export function approvedItemSource(repo:BooksRepo,workId:string,acquisitionId:string,selectedKey:string) {
  const group = repo.selections.get(itemCopyScope(repo.itemJobs.family(workId),workId),acquisitionId,selectedKey);
  if (group?.copies.length) return {workId,acquisitionId,selectedKey,digest:reuseDigest(group)};
}

// Host ingress, never an RPC accepting user-provided download metadata.
export function ingestItemFeed(repo:BooksRepo, services:ItemServices, workId:string, offers:Selection[]) {
  const family = familyFor(services.families,repo.itemJobs.family(workId)).family;
  return repo.transaction(()=>{
    const releaseIds = offers.map(value=>{
      const entry = feedEntry.parse({workId,offer:value});
      if (entry.offer.transfer.clientId!==services.client.id) throw Error("Foreign seed client");
      return repo.releaseInbox.retainItemOffer(family,entry.offer.release.provider,entry.offer.release.id,JSON.stringify(entry));
    });
    const payload = itemFeed.parse({family,workId,releaseIds});
    return repo.createJob({type:"torrent_reuse_feed",payload,idempotencyKey:"reuse-feed:"+reuseDigest(payload)});
  });
}

function evidence(repo:Admission, input:Source) {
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

export function admitItemCopies(repo:Admission,input:Source) {
  return repo.transaction(()=>{
    const owner = "releaseIds" in input ? repo.crossSeed.reuseOwner(input.workId)
      : repo.crossSeed.reuseOwner(input.workId,"version:"+input.acquisitionId,input.selectedKey);
    if (!owner) return;
    const {requestId,userId,version} = owner;
    const rows = evidence(repo,input);
    const decision = JSON.stringify({requestId,version,source:input,digest:reuseDigest(rows)});
    const commandId = "seed:"+reuseDigest(decision);
    const {primary,all} = repo.admit({kind:"items",reason:"reuse",requestId,userId,commandId});
    if (!primary || all.length!==1 || primary.shared) throw Error("Another writer owns the requested seed inventory");
    repo.crossSeed.bindDecision(primary.acquisition.id,decision);
    return primary.acquisition.jobId;
  });
}

export function itemSeedEvidence(repo:BooksRepo, id:string, scope:ItemScope, clientId:string) {
  if (scope.action!=="reuse") return;
  const raw = repo.crossSeed.reuseDecision(id);
  if (raw===null) return;
  const saved = binding.parse(JSON.parse(raw));
  const rows = evidence(repo,saved.source);
  if (scope.workId!==saved.source.workId || scope.items.some(item=>item.active!==saved.version) ||
      rows.some(row=>row.offer.transfer.clientId!==clientId) || reuseDigest(rows)!==saved.digest)
    throw Error("Changed seed source or publication");
  return rows;
}
