import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { libraryFormats } from "@podible/application/formats";
import { feedDecisions } from "../db/lifecycle/decisions";
import { releaseOfferFromResult } from "./release-offer";
import { createHash } from "node:crypto";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { z } from "zod";
import type {
  IndexerMedia,
  SearchResult,
  SearchSource,
} from "./indexer-gateway";
import type { IndexerFailure } from "@podible/application/providers";
import { feedGapDiagnosticsSchema, type FeedGapDiagnostics } from "./feed-gap";
import { AUTOBRR_ID_PREFIX } from "./autobrr";
import { crossSeedFeedReleaseId, releaseActions, type ReleasePurpose } from "./release-feed-history";

export const releaseFeedMedia = libraryFormats;

function releaseDisplayText(text: string, maxLength: number) {
  return text
    .replace(/\b(?:[a-z][a-z0-9+.-]*:\/\/|magnet:\?|www\.)[^\s<>]+/gi, "[redacted]")
    .replace(/\b(?:urn:)?btih:[a-z0-9]+|\b(?:[a-f0-9]{40}|[a-f0-9]{64})\b/gi, "[redacted]")
    .replace(/[\u0000-\u001f\u007f-\u009f]/g, " ")
    .trim()
    .slice(0, maxLength);
}

export const inboxResultSchema = z.object({
  title: z.string().min(1),
  provider: z.string(),
  mediaType: z.enum(libraryFormats),
  sizeBytes: z.number().nonnegative().nullable(),
  url: z
    .url()
    .refine((value) => ["http:", "https:"].includes(new URL(value).protocol)),
  guid: z.string().nullable(),
  infoHash: z.string().nullable(),
  seeders: z.number().nullable(),
  leechers: z.number().nullable(),
  raw: z.record(z.string(), z.unknown()),
});
const digest = (value: string) =>
  createHash("sha256").update(value).digest("hex");
export function feedIdentity(source: SearchSource, media: IndexerMedia) {
  const url = new URL(source.baseUrl);
  url.searchParams.delete("apikey");
  return digest(url.href + ":" + media);
}
export function feedReleaseKey(result: SearchResult<string>) {
  return digest(result.guid ?? result.infoHash ?? result.url);
}

export const MAX_FEED_BOUNDARY_KEYS = 5;
export function boundedFeedBoundary(keys: Iterable<string | null>): string[] {
  const distinct = new Set<string>();
  for (const key of keys) {
    if (key === null) continue;
    if (typeof key !== "string" || !key.length || key.length > 256)
      throw new Error("Invalid feed boundary key");
    distinct.add(key);
    if (distinct.size === MAX_FEED_BOUNDARY_KEYS) break;
  }
  return [...distinct];
}
type FeedBoundarySnapshot = {
  id: string;
  head_key: string | null;
  last_success_at: string | null;
  boundary_json: string | null;
};

/** Feed inventory and domain associations; execution/retry state belongs to operations. */
export class ReleaseInboxRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void = () => {},
  ) {}
  // A registered provider retains only the host's opaque locator, never a
  // retrievable URL. Use the same feed/inbox identity and uniqueness fence.
  retainItemOffer(family:string, provider:string, key:string, payload:string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const media = "items:"+family, feed = digest(JSON.stringify([media,provider])), now = new Date().toISOString();
      typedRun(this.db, dbSql.insertInto("indexer_feeds").orIgnore().values({ id: feed, provider, media_type: media, updated_at: now }));
      const row = typedGet(this.db, sql<{id:number}>`INSERT INTO release_inbox(feed_id,release_key,content_key,payload_json,first_seen_at)
        SELECT id,${digest(key)},${digest(payload)},${payload},${now} FROM indexer_feeds WHERE id=${feed} AND media_type=${media} AND provider=${provider}
        ON CONFLICT(feed_id,release_key,content_key) DO UPDATE SET release_key=excluded.release_key
        WHERE release_inbox.payload_json=excluded.payload_json RETURNING id`);
      if (!row) throw Error("Changed retained feed identity");
      return row.id;
    });
  }
  itemOffer(id:number,family:string) {
    const row = typedGet(this.db, dbSql.selectFrom("release_inbox as i").innerJoin("indexer_feeds as f", "f.id", "i.feed_id")
      .select(["i.payload_json", "i.content_key"]).where("i.id", "=", id).where("f.media_type", "=", "items:" + family));
    if (!row || digest(row.payload_json)!==row.content_key) throw Error("Missing retained item offer");
    return JSON.parse(row.payload_json) as unknown;
  }
  ensureFeed(id: string, provider: string, media: IndexerMedia, now: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      typedRun(
        this.db,
        dbSql
          .insertInto("indexer_feeds")
          .values({
            id,
            provider,
            media_type: media,
            updated_at: now,
          })
          .onConflict((oc) => oc.column("id").doUpdateSet({ provider })),
      );
      return this.feed(id)!;
    });
  }
  feed(id: string) {
    return typedGet(
      this.db,
      dbSql.selectFrom("indexer_feeds").selectAll().where("id", "=", id),
    );
  }
  feeds() {
    return typedAll(
      this.db,
      dbSql
        .selectFrom("indexer_feeds")
        .selectAll()
        .where("id", "not like", AUTOBRR_ID_PREFIX + "%")
        .where("media_type","in",libraryFormats)
        .orderBy("provider")
        .orderBy("media_type"),
    );
  }
  /** Only retained release IDs establish overlap; provider publication dates never do. */
  boundaryKeys(feed: FeedBoundarySnapshot): string[] {
    if (feed.boundary_json && feed.boundary_json.length <= 2048) {
      try {
        const keys: unknown = JSON.parse(feed.boundary_json);
        if (Array.isArray(keys) && keys.length > 0 && keys.length <= MAX_FEED_BOUNDARY_KEYS &&
            keys.every(key => typeof key === "string" && key.length > 0 && key.length <= 256))
          return boundedFeedBoundary([feed.head_key, ...keys]);
      } catch { /* Legacy/corrupt snapshots retain the known head, never an invented boundary. */ }
    }
    const head = feed.head_key;
    if (!head || !feed.last_success_at) return boundedFeedBoundary([head]);
    const captured = typedGet(this.db, dbSql.selectFrom("release_inbox")
      .select(["id", "first_seen_at"]).where("feed_id", "=", feed.id)
      .where("release_key", "=", head).where("first_seen_at", "<=", feed.last_success_at)
      .orderBy("id", "desc").limit(1));
    if (!captured) return [head];
    // Legacy ingest wrote newest-first rows and the cursor in the same commit/capture time.
    // Same-feed IDs following that captured head prove prior capture, unlike pubDate alone.
    const older = typedAll(this.db, dbSql.selectFrom("release_inbox")
      .select("release_key").select(eb => eb.fn.min<number>("id").as("capture_order"))
      .where("feed_id", "=", feed.id).where("first_seen_at", "=", captured.first_seen_at)
      .where("id", ">=", captured.id).groupBy("release_key").orderBy("capture_order")
      .limit(MAX_FEED_BOUNDARY_KEYS));
    return boundedFeedBoundary([head, ...older.map(row => row.release_key)]);
  }
  entries(ids: number[]) {
    if (!ids.length) return [];
    if (
      ids.length > 1000 ||
      ids.some((id) => !Number.isSafeInteger(id) || id <= 0)
    )
      throw new Error("Invalid inbox entry IDs");
    return typedAll(
      this.db,
      dbSql
        .selectFrom("release_inbox")
        .selectAll()
        .where("id", "in", ids)
        .orderBy("id"),
    ).map((row) => ({
      ...row,
      result: inboxResultSchema.parse(JSON.parse(row.payload_json)),
    }));
  }
  /** Explicit backfills pin an inbox high-water mark without moving RSS boundaries. */
  retainedHighWater(): number {
    return (typedGet(this.db, dbSql.selectFrom("release_inbox").select(sql<number>`COALESCE(MAX(id),0)`.as("id")))!).id;
  }
  recordPick(releaseId: number | undefined, media: IndexerMedia, targetId: number, purpose: Exclude<ReleasePurpose, "cross-seed">) {
    if (releaseId === undefined) return;
    immediateTransaction(this.db, this.beforeWrite, () => {
      const kind = media === "audio" || media === "ebook" ? `book:${media}` : media;
      typedRun(this.db, sql`INSERT OR IGNORE INTO release_feed_picks(release_id,target_kind,target_id,purpose)
        SELECT i.id,${kind},${targetId},${purpose} FROM release_inbox i JOIN indexer_feeds f ON f.id=i.feed_id WHERE i.id=${releaseId} AND f.media_type=${media}`);
    });
  }

  releaseFeedPage({ media, cursor, limit, pickedOnly }: { media?: IndexerMedia; cursor?: number; limit: number; pickedOnly?: boolean }) {
    const pageSize = limit + 1;
    const seededReleaseId = sql.raw(crossSeedFeedReleaseId);
    const beforeCursor = cursor === undefined ? sql`` : sql`AND release_inbox.id < ${cursor}`;
    const matchMedia = media === undefined ? sql`AND feed.media_type IN (${sql.join(releaseFeedMedia)})`
      : sql`AND feed.media_type = ${media}`;
    // For sparse media, seek each matching feed's (feed_id, id) index rather than walking unrelated releases.
    const page = (pickedOnly ? sql<{ id: number }>`(
        WITH acquired AS (
          SELECT p.release_id AS id FROM release_feed_picks p
          CROSS JOIN release_inbox inbox ON inbox.id=p.release_id
          CROSS JOIN indexer_feeds feed ON feed.id=inbox.feed_id
          WHERE 1=1 ${cursor === undefined ? sql`` : sql`AND p.release_id < ${cursor}`} ${matchMedia}
          GROUP BY p.release_id ORDER BY p.release_id DESC LIMIT ${pageSize}
        ), seeded AS (
          SELECT ${seededReleaseId} AS id FROM lifecycle_reuse_operations op
          CROSS JOIN release_inbox inbox ON inbox.id=${seededReleaseId}
          CROSS JOIN indexer_feeds feed ON feed.id=inbox.feed_id

            WHERE op.outcome_kind='seeding'
            AND ${seededReleaseId} > 0
            ${cursor === undefined ? sql`` : sql`AND ${seededReleaseId} < ${cursor}`} ${matchMedia}
          GROUP BY ${seededReleaseId} ORDER BY id DESC LIMIT ${pageSize}
        )
        SELECT id FROM acquired UNION SELECT id FROM seeded ORDER BY id DESC LIMIT ${pageSize}
      )` : media
      ? sql<{ id: number }>`(
          SELECT candidate.value AS id
          FROM indexer_feeds AS feed
          CROSS JOIN json_each((SELECT json_group_array(id) FROM (
            SELECT id FROM release_inbox WHERE feed_id = feed.id ${beforeCursor}
            ORDER BY id DESC LIMIT ${pageSize}
          ))) AS candidate
          WHERE feed.media_type = ${media}
          ORDER BY id DESC LIMIT ${pageSize}
        )`
      : sql<{ id: number }>`(
          SELECT release_inbox.id FROM release_inbox CROSS JOIN indexer_feeds
          WHERE indexer_feeds.id = release_inbox.feed_id
            AND indexer_feeds.media_type IN (${sql.join(releaseFeedMedia)}) ${beforeCursor}
          ORDER BY release_inbox.id DESC LIMIT ${pageSize}
        )`).as("page");
    const rows = typedAll(this.db, dbSql.selectFrom(page)
      .innerJoin("release_inbox", "release_inbox.id", "page.id")
      .innerJoin("indexer_feeds", "indexer_feeds.id", "release_inbox.feed_id")
      .select([
        "page.id", "indexer_feeds.media_type as media",
        "release_inbox.first_seen_at as receivedAt",
        sql<string>`json_extract(release_inbox.payload_json, '$.title')`.as("title"),
        sql<string>`json_extract(release_inbox.payload_json, '$.provider')`.as("provider"),
      ])
      .$narrowType<{ media: IndexerMedia }>()
      .orderBy("page.id", "desc"));
    const pageRows = rows.slice(0, limit);
    if (!pageRows.length) return { items: [], nextCursor: null };

    const ids = pageRows.map(row => row.id);
    const actions = releaseActions(this.db, ids);
    const reviews = typedAll(this.db, sql<{release:number;kind:string;item:number;job:number;payload:string}>`
      SELECT c.release_id AS release,replace(c.target_kind,'book:','') AS kind,c.target_id AS item,
        c.job_id AS job,i.payload_json AS payload
      FROM json_each(${JSON.stringify(ids)}) p CROSS JOIN release_considerations c ON c.release_id=p.value
      JOIN release_inbox i ON i.id=c.release_id
      ORDER BY c.created_at DESC,c.job_id DESC`);
    const history=feedDecisions(this.db,reviews.map(row=>row.job));
    const seen=new Set<string>();
    for (const row of reviews) {
      const scope=[row.release,row.kind,row.item].join(":");
      if (seen.has(scope)) continue;
      seen.add(scope);
      const offers=history.get(row.job);
      if (!offers) continue;
      const result=inboxResultSchema.safeParse(JSON.parse(row.payload));
      if (!result.success) continue;
      const decision=offers.get("offer:"+releaseOfferFromResult(result.data).key);
      if (!decision) continue;
      const matches=actions.get(row.release)?.filter(a=>a.targetKind===row.kind &&
        a.targetId===row.item && a.purpose!=="cross-seed");
      if (matches?.length===1) matches[0]!.decision=decision;
    }
    return {
      items: pageRows.map(row => ({
        id: row.id,
        title: releaseDisplayText(row.title, 512),
        provider: releaseDisplayText(row.provider, 120),
        media: row.media,
        receivedAt: row.receivedAt,
        actions: (actions.get(row.id) ?? []).map(action => ({
          ...action, title: action.title === null ? null : releaseDisplayText(action.title, 300),
        })),
      })),
      nextCursor: rows.length > limit ? pageRows.at(-1)!.id : null,
    };
  }
  retainedPage(media: IndexerMedia, afterId: number, throughId: number, limit = 100) {
    z.enum(libraryFormats).parse(media);
    for (const value of [afterId, throughId]) z.number().int().nonnegative().safe().parse(value);
    z.number().int().min(1).max(1000).parse(limit);
    const rows = typedAll(this.db, dbSql.selectFrom("release_inbox")
      .innerJoin("indexer_feeds", "indexer_feeds.id", "release_inbox.feed_id")
      .selectAll("release_inbox").where("indexer_feeds.media_type", "=", media)
      .where("release_inbox.id", ">", afterId).where("release_inbox.id", "<=", throughId)
      .orderBy("release_inbox.id").limit(limit));
    return rows.map(row => ({ ...row, result: inboxResultSchema.parse(JSON.parse(row.payload_json)) }));
  }
  /** Retain server search results, returning existing IDs too; never updates a feed cursor. */
  retainSearchResults(feedId: string, results: SearchResult<IndexerMedia>[], now: string) {
    if (results.length > 150) throw new Error("Search retention batch exceeds 150 results");
    const feed = this.feed(feedId);
    if (!feed || results.some(result => result.mediaType !== feed.media_type)) throw new Error("Search retention media does not match its feed");
    this.ingest(feedId, results, now);
    return results.map(result => {
      const row = typedGet(this.db, dbSql.selectFrom("release_inbox").selectAll()
        .where("feed_id", "=", feedId).where("release_key", "=", feedReleaseKey(result))
        .where("content_key", "=", digest(JSON.stringify([result.title, result.sizeBytes, result.infoHash]))));
      if (!row) throw new Error("Search result was not retained");
      return { ...row, result: inboxResultSchema.parse(JSON.parse(row.payload_json)) };
    });
  }
  ingest(feedId: string, results: SearchResult<IndexerMedia>[], now: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => this.ingestRows(feedId, results, now));
  }
  private ingestRows(feedId: string, results: SearchResult<IndexerMedia>[], now: string) {
    const inserted: number[] = [];
    for (const raw of results) {
      // Keep useful provider identity attributes, not arbitrary HTML descriptions.
      const result = inboxResultSchema.parse({
        ...raw,
        raw: {
          attr: raw.raw.attr,
          category: raw.raw.category,
          pubDate: raw.raw.pubDate,
        },
      });
      const row = typedGet(
        this.db,
        dbSql
          .insertInto("release_inbox")
          .values({
            feed_id: feedId,
            release_key: feedReleaseKey(result),
            content_key: digest(
              JSON.stringify([result.title, result.sizeBytes, result.infoHash]),
            ),
            payload_json: JSON.stringify(result),
            first_seen_at: now,
          })
          .onConflict((oc) =>
            oc.columns(["feed_id", "release_key", "content_key"]).doNothing(),
          )
          .returning("id"),
      );
      if (row) inserted.push(row.id);
      else
        typedRun(
          this.db,
          dbSql
            .updateTable("release_inbox")
            .set({ payload_json: JSON.stringify(result) })
            .where("feed_id", "=", feedId)
            .where("release_key", "=", feedReleaseKey(result))
            .where(
              "content_key",
              "=",
              digest(
                JSON.stringify([
                  result.title,
                  result.sizeBytes,
                  result.infoHash,
                ]),
              ),
            ),
        );
    }
    return inserted;
  }
  succeed(
    id: string,
    head: string | null,
    gap: string | null,
    now: string,
    expectedHead?: string | null,
    boundaryKeys?: readonly string[],
    expectedBoundaryJson?: string | null,
    gapDiagnostics?: FeedGapDiagnostics | null,
  ) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      const previous = this.feed(id)!;
      if (
        expectedHead !== undefined &&
        previous.head_key !== expectedHead &&
        previous.head_key !== head
      )
        return;
      if (expectedBoundaryJson !== undefined && previous.boundary_json !== expectedBoundaryJson)
        return;
      const boundary = boundedFeedBoundary([head, ...(boundaryKeys ?? []), ...this.boundaryKeys(previous)]);
      typedRun(
        this.db,
        dbSql
          .updateTable("indexer_feeds")
          .set({
            head_key: head ?? previous.head_key,
            boundary_json: boundary.length ? JSON.stringify(boundary) : null,
            last_polled_at: now,
            last_success_at: now,
            last_error: null,
            retry_at: null,
            gap_since: previous.gap_since ?? (gap ? now : null),
            gap_note: previous.gap_note ?? gap,
            gap_diagnostics_json: gap && gapDiagnostics
              ? JSON.stringify(feedGapDiagnosticsSchema.parse(gapDiagnostics))
              : previous.gap_diagnostics_json,
            updated_at: now,
          })
          .where("id", "=", id)
          .where("head_key", previous.head_key === null ? "is" : "=", previous.head_key)
          .where("boundary_json", previous.boundary_json === null ? "is" : "=", previous.boundary_json),
      );
    });
  }
  fail(
    id: string,
    failure: IndexerFailure,
    now: string,
    expectedSuccessAt?: string | null,
  ) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      if (
        expectedSuccessAt !== undefined &&
        this.feed(id)?.last_success_at !== expectedSuccessAt
      )
        return;
      typedRun(
        this.db,
        dbSql
          .updateTable("indexer_feeds")
          .set({
            last_polled_at: now,
            last_error: failure.message,
            retry_at:
              failure.retryAt === null
                ? null
                : new Date(failure.retryAt).toISOString(),
            updated_at: now,
          })
          .where("id", "=", id),
      );
    });
  }
  considered(
    releaseId: number,
    kind: string,
    targetId: number,
    revision: string,
  ) {
    return typedGet(
      this.db,
      dbSql
        .selectFrom("release_considerations")
        .select("job_id")
        .where("release_id", "=", releaseId)
        .where("target_kind", "=", kind)
        .where("target_id", "=", targetId)
        .where("target_revision", "=", revision),
    );
  }
  /** Read retained matching evidence, independent of the acquisition's later outcome. */
  consideredEntries(kind: string, targetId: number, limit = 1000) {
    if (!Number.isSafeInteger(targetId) || targetId <= 0 ||
        !Number.isSafeInteger(limit) || limit < 1 || limit > 1000)
      throw new Error("Invalid considered inbox lookup");
    return typedAll(
      this.db,
      dbSql.selectFrom("release_inbox")
        .innerJoin("release_considerations", "release_considerations.release_id", "release_inbox.id")
        .selectAll("release_inbox")
        .distinct()
        .where("release_considerations.target_kind", "=", kind)
        .where("release_considerations.target_id", "=", targetId)
        .orderBy("release_inbox.id", "desc")
        .limit(limit),
    ).map((row) => ({ ...row, result: inboxResultSchema.parse(JSON.parse(row.payload_json)) }));
  }
  consideredForDispatch(
    releaseId: number,
    kind: string,
    targetId: number,
    sourceJobId: number,
  ) {
    return typedGet(
      this.db,
      dbSql
        .selectFrom("release_considerations")
        .select("job_id")
        .where("release_id", "=", releaseId)
        .where("target_kind", "=", kind)
        .where("target_id", "=", targetId)
        .where("source_job_id", "=", sourceJobId),
    );
  }
  consider(
    releaseId: number,
    kind: string,
    targetId: number,
    revision: string,
    jobId: number,
    note: string,
    sourceJobId = jobId,
  ) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      typedRun(
        this.db,
        dbSql.insertInto("release_considerations").values({
          release_id: releaseId,
          target_kind: kind,
          target_id: targetId,
          target_revision: revision,
          job_id: jobId,
          source_job_id: sourceJobId,
          decision_note: note,
          created_at: new Date().toISOString(),
        }),
      );
    });
  }
}
