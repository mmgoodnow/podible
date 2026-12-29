import type { Database } from "bun:sqlite";
import type { LibraryFormat } from "@podible/application/formats";
import type { Page } from "@podible/engine/values/engine";
import type { Some } from "@podible/engine/values/evidence";
import { appendEvent, recorded } from "@podible/lifecycle/engine-journal";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { LibraryStore } from "../../db/library-store";
import { AUTOBRR_ID_PREFIX } from "../../media/autobrr";
import { enqueueReleaseMatches } from "../../media/enqueue-release-matches";
import { retainedRelease } from "../../media/release-retrieval";
import { releaseOfferFromResult, type ReleaseOffer } from "../../media/release-offer";
import { feedOrigin, listing } from "../../media/lifecycle-listings";
import { releaseInbox } from "./transfers";

export function offers(db: Database, ids: number[]) {
  const entries = releaseInbox(db).entries(ids);
  if (entries.length !== ids.length) throw Error("Missing feed entries");
  return entries.map(({ id, result, feed_id, first_seen_at }) => ({
    ...releaseOfferFromResult(result), inboxId: id, endpoint: feed_id, firstSeenAt: first_seen_at,
    via: feed_id.startsWith(AUTOBRR_ID_PREFIX) ? "push" as const : "rss" as const, media: result.mediaType,
  }));
}

// The offer key is shared across media. Bind the inbox row and source
// separately before taking its current URL, including after a cooldown.
export function currentFeedOffer(db:Database, media:string, id:number, prior?:ReleaseOffer, endpoint?:string) {
  const [row]=offers(db,[id]);
  // A mixed feed can contain other categories than the poll requested.
  if (!row || row.inboxId!==id || row.media!==media || (endpoint!==undefined && row.endpoint!==endpoint))
    throw Error("Retained feed entry changed identity or media type");
  return prior ? retainedRelease(prior,row) : row;
}

function nonempty<T>(rows: T[]): Some<T> {
  if (!rows.length) throw Error("Empty discovery batch");
  return [rows[0]!, ...rows.slice(1)];
}

export type Offer = ReturnType<typeof offers>[number];
export function describe(rows: Offer[]) {
  const byId=new Map(rows.map(o=>[o.key,o]));
  const listings=nonempty([...byId.values()].map(o=>listing(o,[feedOrigin(o)])));
  const index=nonempty(listings.map(({id,revision,bytes})=>({
    id,source:{source:byId.get(id)!.provider,externalId:id,revision},
    ...(bytes!==undefined ? {bytes} : {}),
  })));
  return {listings,index,revision:fingerprint(listings)};
}

export function arrival(db:Database, ids:number[]) {
  const rows=offers(db,ids);
  const {index,revision}=describe(rows);
  const page:Page={id:"page:"+fingerprint(ids),revision,listings:index};
  const input={id:page.id,at:rows[0]!.firstSeenAt,event:{kind:"arrived" as const,page}};
  return {rows,input};
}

// Store each observation before the cursor or webhook can be acknowledged.
// The delivery job only schedules consumption of the already durable input.
export function acceptFeed(db:Database, jobs:Pick<LibraryStore,"schedule">,
  source:string, media:LibraryFormat, ids:number[]) {
  if (!db.inTransaction) throw Error("Unfenced release intake");
  enqueueReleaseMatches({
    schedule(command) {
      const job=jobs.schedule(command);
      const {input}=arrival(db,command.payload.releaseIds);
      if (!recorded(db,input)) appendEvent(db,input,{sourceJobId:job.id});
      return job;
    },
  },source,media,ids);
}
