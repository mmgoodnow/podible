import { copyId, dispatch } from "@podible/application/reuse-command";
import { reuseDigest } from "@podible/application/reuse-digest";
import type { Selection } from "@podible/application/item-command";
import { selectedCopyId } from "@podible/lifecycle/selections";
import type { z } from "zod";
import type { ReleaseRow } from "../../src/app-types";
import { crossSeedCommandSchema, seedCommandHash, type CrossSeedReceipt, type CrossSeedScope, type CrossSeedOrigin } from "../../src/media/cross-seed-state";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import type { forItemMatches, forQueueCrossSeed, forScheduleBookCopies } from "./inputs";

// Data only for tests that open databases containing pre-engine operation
// receipts. New admission and worker behavior are exercised through RPC.
function pastReceipt(db: History["db"], kind: "torrent_reuse" | "torrent_reuse_feed", payload: unknown, key: string) {
  // Represent an already completed row on an upgraded installation. Retired
  // names are intentionally absent from the live service registry.
  const now = Date.now();
  return db.query<{id:number}, [string,string,string,string,string,number,number]>(`INSERT INTO operations
    (id,kind,stage,status,input_json,created_at,dedupe_key,max_attempts,due_ms,updated_ms)
    VALUES(?,?,'plan','done',?,?,?,3,?,?)
    ON CONFLICT(dedupe_key) DO UPDATE SET dedupe_key=excluded.dedupe_key RETURNING receipt AS id`)
    .get("historical:"+key,kind,JSON.stringify(payload),new Date(now).toISOString(),key,now,now)!;
}
type Legacy = CrossSeedReceipt & {jobId:number};
type History = ReturnType<typeof forQueueCrossSeed>;
function historical(receipt:CrossSeedReceipt):Legacy {
  if (!receipt.jobId) throw Error("Expected historical job");
  return {...receipt,jobId:receipt.jobId};
}

export function historicalSeed(repo:History, input:z.input<typeof crossSeedCommandSchema>,
  origin:CrossSeedOrigin="manual", inventoryRevision?:string) {
  return repo.transaction(()=>{
    const command=crossSeedCommandSchema.parse(input);
    const {operationId}=command;
    const existing=repo.crossSeed.receipt(operationId);
    if (existing) {
      const first=existing.command.policy;
      const same=first.version===1 && command.policy.minimumReuseRatio===first.minimumReuseRatio &&
        command.policy.maximumExtraBytes===first.maximumExtraBytes && seedCommandHash({...command,policy:first})===existing.commandHash;
      if (!same && existing.commandHash!==seedCommandHash(command)) throw Error("UUID belongs to another command");
      return historical(existing);
    }
    const offer=crossSeedOffer(repo.db,command);
    const {id:jobId}=pastReceipt(repo.db,"torrent_reuse",{operationId},"torrent-reuse:"+operationId);
    const row:Legacy={command,commandHash:seedCommandHash(command),jobId,origin,inventoryRevision,
      offerKey:offer.key,advertisedHash:offer.infoHash ?? undefined,feedReleaseId:offer.inboxId,createdAt:new Date().toISOString()};
    repo.crossSeed.saveReceipt(row);
    return row;
  });
}

type Match = {selectionCopyId?:string;releaseId?:number;origin:CrossSeedOrigin;backfillId?:string};
export function historicalMatches(repo:History,scope:CrossSeedScope,matches:Match[]) {
  const revision=repo.crossSeed.contentRevision(scope);
  return matches.map(({selectionCopyId,releaseId,origin,backfillId})=>{
    const source={scope,selectionCopyId,releaseId};
    const offer=crossSeedOffer(repo.db,crossSeedCommandSchema.parse({...source,operationId:crypto.randomUUID()}));
    const operationId=selectedCopyId(JSON.stringify([scope.media,scope.targetId,offer.key,revision,backfillId ?? null]));
    const saved=repo.crossSeed.attemptsForOffer(scope,offer.key,offer.infoHash ?? undefined)
      .find(r=>r.inventoryRevision===revision || repo.crossSeed.hasRegistration(r));
    if (!saved) return {queued:true,receipt:historicalSeed(repo,{...source,operationId},origin,revision)};
    const origins=saved.origins ?? (saved.origin ? [saved.origin] : []);
    const receipt={...historical(saved),origins:[...new Set([...origins,origin])],feedReleaseId:saved.feedReleaseId ?? releaseId};
    repo.crossSeed.saveReceipt(receipt);
    return {queued:false,receipt};
  });
}

export function historicalBookDispatch(repo:ReturnType<typeof forScheduleBookCopies>,release:Pick<ReleaseRow,"id"|"book_id"|"media_type">) {
  const input={scope:{media:release.media_type,targetId:release.book_id},acquisitionId:release.id};
  const id=copyId(JSON.stringify(input));
  repo.operations.enqueue(id,dispatch.kind,dispatch.stage,input);
  return id;
}

export function historicalItemFeed(repo:ReturnType<typeof forItemMatches>,services:{client:{id:string}},workId:string,offers:Selection[]) {
  const family=repo.itemJobs.family(workId);
  const itemIds=repo.itemJobs.feedRequests(workId).flatMap(row=>row.ids).sort();
  if (!repo.crossSeed.reuseOwner(workId) && !itemIds.length) return;
  const releaseIds=offers.map(offer=>{
    if (offer.transfer.clientId!==services.client.id) throw Error("Foreign seed client");
    return repo.releaseInbox.retainItemOffer(family,services.client.id,offer.release.provider,
      offer.release.id,JSON.stringify({workId,offer}),new Date().toISOString()).id;
  });
  const payload={family,workId,releaseIds,...(itemIds.length && {itemIds})};
  return pastReceipt(repo.db,"torrent_reuse_feed",payload,"historical-feed:"+reuseDigest(payload));
}
