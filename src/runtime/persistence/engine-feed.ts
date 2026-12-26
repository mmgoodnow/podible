import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { LibraryFormat } from "@podible/application/formats";
import { step } from "@podible/engine/step";
import type { FeedInput, FeedState } from "@podible/engine/values/engine";
import type { Listing } from "@podible/engine/values/evidence";
import type { Registration } from "@podible/engine/values/family";
import { assignFeed, recordFeedDecision } from "@podible/lifecycle/engine-journal";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { JobStore } from "../../db/job-store";
import { AUTOBRR_ID_PREFIX } from "../../media/autobrr";
import { releaseOfferFromResult } from "../../media/release-offer";
import { feedOrigin, listing, type FeedOffer } from "../../media/lifecycle-listings";
import { defaultPolicy } from "../../media/lifecycle-policy";
import { mentionedItems } from "../../media/lifecycle-matching";
import { releaseInbox } from "./transfers";
import { projectCatalog, readActive } from "./engine-request";
import { scopes } from "./engine-feed-targets";
import { openOwners, reserveFeed } from "./engine-feed-storage";
import { signalFeed } from "./engine-feed-signal";

export { wantedFormats } from "./engine-feed-targets";

export type { FeedOffer } from "../../media/lifecycle-listings";

function feedOffers(db: Database, ids: number[], format?: LibraryFormat): FeedOffer[] {
  const entries = releaseInbox(db).entries(ids);
  if (entries.length !== ids.length || entries.some(e => format && format !== e.result.mediaType))
    throw Error("Missing or mismatched feed entries");
  return entries.map(({ id, result, feed_id, first_seen_at }) => ({
    ...releaseOfferFromResult(result), inboxId: id, endpoint: feed_id, firstSeenAt: first_seen_at,
    via: feed_id.startsWith(AUTOBRR_ID_PREFIX) ? "push" : "rss",
  }));
}

// An assignment remains pending until the owning job has durably saved the
// exact input. A crash between reading the inbox and committing cannot lose it.
function pendingIds(db: Database, jobId: number, generation: number) {
  const pending = typedAll(db, sql<{ id: number }>`
    SELECT d.release_id AS id FROM lifecycle_engine_deliveries d
    WHERE d.job_id=${jobId} AND d.release_id NOT IN (
      SELECT seen.value FROM lifecycle_engine_events e
      JOIN json_each(coalesce(e.facts->'$.feed.inboxIds',e.facts->'$.inboxIds')) seen
      WHERE e.job_id=${jobId} AND e.generation=${generation} AND seen.type='integer'
    ) ORDER BY d.release_id LIMIT 100`);
  return pending.map(row => row.id);
}

export function pendingFeed(db: Database, jobId: number, generation: number) {
  return feedOffers(db, pendingIds(db, jobId, generation));
}

function batch(offers: FeedOffer[]): [Listing, ...Listing[]] {
  const rows = offers.map(offer => listing(offer, [feedOrigin(offer)]));
  if (!rows.length) throw Error("Empty discovery batch");
  return [rows[0]!, ...rows.slice(1)];
}

function* targets(db: Database, registration: Registration, media: LibraryFormat,
  listings: [Listing, ...Listing[]], batchId: string) {
  const revision = fingerprint(listings);
  for (const [target, claims] of scopes(db, media)) {
    const { catalog, format } = projectCatalog(db, claims[0]!.work, media, claims.map(c => c.item));
    if (registration.format !== format) throw Error("Mismatched feed reader");
    const reading = registration.reader.readListings({
      catalog, listings,
      key: { work: catalog.work, catalog: catalog.revision, format, reader: registration.readerVersion,
        schema: registration.schema, kind: "listings", batch: batchId, revision },
    });
    const mentioned = mentionedItems(reading);
    const matches = claims.filter(c => mentioned.has(c.item));
    if (matches.length) yield { target, matches, catalog, reading };
  }
}

// An identity match can wake the dispatcher while another page is pending.
// Whether to acquire anything is decided under the delivery transaction.
export function interested(db: Database, registration: Registration, media: LibraryFormat,
  listings: [Listing, ...Listing[]]) {
  return !targets(db, registration, media, listings, "feed:pending").next().done;
}

export function routeFeed(db: Database, jobs: JobStore, registration: Registration,
  media: LibraryFormat, sourceJobId: number, ids: number[]) {
  if (!db.inTransaction) throw Error("Feed admission requires a fenced transaction");
  const listings = batch(feedOffers(db, ids, media));
  let retry = false;
  for (const { target, matches, catalog, reading } of targets(db, registration, media, listings, "feed:" + sourceJobId)) {
    const requested = new Set(matches.map(c => c.item));
    const owners = openOwners(db, [...requested], sourceJobId);
    const items = catalog.items.filter(i => requested.has(i.id));
    const policy = defaultPolicy({ ...catalog, items }, registration);
    const counts = new Map<number, number>();
    function count(job: number, generation: number) {
      if (!counts.has(job)) {
        const pending = pendingIds(db, job, generation);
        counts.set(job, new Set([...pending, ...ids]).size);
      }
      return counts.get(job)!;
    }
    const state: FeedState = {
      catalog: { work: catalog.work, revision: catalog.revision, fields: registration.fields, items, queries: [] },
      policy,
      items: matches.map(({ item }) => ({
        item, active: readActive(db, item) ?? null,
        owners: owners.filter(o => o.item === item).map(o => ({
          job: o.job, busy: !!o.busy, delivered: !!o.delivered, pendingAfterDelivery: count(o.job, o.generation),
        })),
      })),
    };
    const input: FeedInput = {
      id: reading.key.input.batch + ":" + target, at: new Date().toISOString(), event: { kind: "consider", reading },
    };
    const decision = step(state, input);
    if (decision.changes.some(c => c.kind === "retry")) retry = true;
    const selected = new Set(decision.changes.flatMap(c => c.kind === "open" || c.kind === "deliver" ? [c.item] : []));
    const assigned = matches.filter(c => selected.has(c.item));
    const recipients = recordFeedDecision(db, sourceJobId, String(target), state, input, decision,
      commit => reserveFeed(db, jobs, media, target, assigned, commit));
    for (const { acquisition } of recipients) {
      assignFeed(db, acquisition.jobId, sourceJobId, ids);
      signalFeed(db, acquisition.jobId);
    }
  }
  return retry;
}
