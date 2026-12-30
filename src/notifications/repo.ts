import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import { requestReads } from "../db/lifecycle/request-reads";
import { publicationSql } from "../db/lifecycle/publication-reads";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { NotificationOutbox } from "./outbox";

export type WatchTitle = { kind: "movie" | "tv"; tmdbId: number };
type Watch = { userId: number; tv?: { entryId: number; episodeIds: number[] } };
export type WatchStatus = "unavailable" | "eligible" | "watching";
type Audience = {
  acquisition: string;
  recipient?: { id: string; userId: number; items: ReadonlySet<string> };
  deferred: ReadonlySet<number>;
};
type WatchUpdate = { key: string; watch: Watch };
const watchPrefix = ({ kind, tmdbId }: WatchTitle) => `notifications:watch:v1:${kind}:${tmdbId}:`;



export class NotificationsRepo {
  constructor(private db: Database, private beforeWrite: () => void) {}

  get delivery() { return new NotificationOutbox(this.db, this.beforeWrite); }

  private row(key: string) {
    return typedGet(this.db, dbSql.selectFrom("app_state").select(["key", "value_json", "updated_at"]).where("key", "=", key));
  }

  private remove(key: string) { typedRun(this.db, dbSql.deleteFrom("app_state").where("key", "=", key)); }

  watchStatus(userId: number, title: WatchTitle): WatchStatus {
    if (this.row(watchPrefix(title) + userId)) return "watching";
    return this.eligibleWatch(userId, title) ? "eligible" : "unavailable";
  }

  setWatch(userId: number, title: WatchTitle, enabled: boolean): WatchStatus {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const key = watchPrefix(title) + userId;
      if (!enabled) {
        this.remove(key);
        return this.watchStatus(userId, title);
      }
      if (this.row(key)) return "watching";
      const watch = this.eligibleWatch(userId, title);
      if (!watch) return "unavailable";
      typedRun(this.db, dbSql.insertInto("app_state").values({
          key, value_json: JSON.stringify(watch), updated_at: new Date().toISOString(),
        }));
      return "watching";
    });
  }

  private eligibleWatch(userId: number, { kind, tmdbId }: WatchTitle): Watch | null {
    const history = requestReads;
    const publication = publicationSql();
    if (kind === "movie") {
      const pending = typedGet(this.db, sql`SELECT 1 FROM movies m
        WHERE m.tmdb_id=${tmdbId} AND NOT EXISTS (SELECT 1 FROM ${sql.raw(publication.movies)} t WHERE t.movie_id=m.id AND t.active_version_id IS NOT NULL)
        AND EXISTS (SELECT 1 FROM ${sql.raw(publication.moviePolicies)} t JOIN ${sql.raw(history.movie)} r ON r.target_id=t.id
          LEFT JOIN retention_resources p ON p.namespace='movie-target' AND p.resource_id=CAST(t.id AS TEXT)
          WHERE t.movie_id=m.id AND r.withdrawn_at IS NULL AND p.desired_presence IS NOT 'evicted')`);
      return pending ? { userId } : null;
    }
    const entries = typedAll(this.db, dbSql.selectFrom("tv_entries").select("id").where(sql<boolean>`json_extract(metadata_json,'$.tmdbId')=${tmdbId}`).limit(2));
    if (entries.length !== 1) return null;
    const entryId = entries[0]!.id;
    const episodes = typedAll(this.db, sql<{ id: number }>`SELECT DISTINCT m.episode_id AS id
      FROM ${sql.raw(publication.tvPolicies)} t JOIN ${sql.raw(history.tv)} r ON r.target_id=t.id JOIN ${sql.raw(history.wanted)} m ON m.request_id=r.id AND m.entry_id=t.entry_id
      JOIN tv_episode_numbering n ON n.entry_id=m.entry_id AND n.episode_id=m.episode_id AND n.scheme='tvdb:aired'
      LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(t.id AS TEXT)
      WHERE t.entry_id=${entryId} AND r.withdrawn_at IS NULL AND p.desired_presence IS NOT 'evicted'
        AND n.season IS NOT NULL AND n.episode IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM ${sql.raw(publication.episodes)} a WHERE a.entry_id=m.entry_id AND a.episode_id=m.episode_id)
      ORDER BY m.episode_id`);
    return episodes.length ? { userId, tv: { entryId, episodeIds: episodes.map(row => row.id) } } : null;
  }

  private watches(title: WatchTitle) {
    const prefix = watchPrefix(title);
    return typedAll(this.db, dbSql.selectFrom("app_state as s")
      .innerJoin("users as u", join => join.on(sql<boolean>`u.id=json_extract(s.value_json,'$.userId')`))
      .select(["s.key", "s.value_json", "s.updated_at"]).where("s.key", ">=", prefix).where("s.key", "<", prefix + "~")
      .$narrowType<{ key: string }>())
      .map(row => ({ key: row.key, watch: JSON.parse(row.value_json) as Watch }));
  }

  private consumeWatches(remove: string[], updates: WatchUpdate[], now: string) {
    if (!this.db.inTransaction) throw new Error("Watch updates require the publication transaction");
    this.beforeWrite();
    if (remove.length) typedRun(this.db, dbSql.deleteFrom("app_state").where(sql<boolean>`key IN (SELECT value FROM json_each(${JSON.stringify(remove)}))`));
    if (updates.length) typedRun(this.db, sql`UPDATE app_state AS s SET value_json=json_extract(changes.value,'$.watch'),updated_at=${now}
      FROM json_each(${JSON.stringify(updates)}) AS changes WHERE s.key=json_extract(changes.value,'$.key')`);
  }

  // A request can be fulfilled by several acquisitions. Use the engine's
  // request identity for its email, and the acquisition for watches and push.
  private announce({ acquisition, recipient }: Audience, owner: { title: string; message: string },
    items: { item: string; title: string; episode?: string; watchers: number[] }[], now: string) {
    const recipients = new Map<number, string[]>();
    for (const {item, watchers, episode} of items) {
      const users = new Set(watchers);
      if (recipient?.items.has(item)) users.add(recipient.userId);
      for (const user of users) {
        const episodes = recipients.get(user) ?? [];
        if (episode) episodes.push(episode);
        recipients.set(user, episodes);
      }
    }
    const watchers = [];
    for (const [userId, episodes] of recipients) {
      const id = recipient?.userId === userId ? recipient.id : JSON.stringify([acquisition, userId]);
      const email = { id, userId, title: items[0]!.title, episode: episodes.sort().join(", ") || null };
      if (recipient?.userId === userId) this.delivery.enqueue(id, null, [email], now);
      else watchers.push(email);
    }
    this.delivery.enqueue(acquisition, owner, watchers, now);
  }

  /** Consume watches in the same transaction as the verified notification receipt. */
  moviePublished(targetId: number, audience: Audience) {
    const movie = typedGet(this.db, sql<{ tmdbId: number; title: string }>`SELECT m.tmdb_id AS tmdbId,
      json_extract(m.metadata_json,'$.title') ||
        coalesce(' (' || json_extract(t.policy_json,'$.cut') || ')','') ||
        CASE WHEN (SELECT min(json_extract(value,'$.resolution')) FROM json_each(t.policy_json,'$.tiers'))=2160
          THEN ' (4K)' ELSE '' END AS title FROM ${sql.raw(publicationSql().moviePolicies)} t
      JOIN movies m ON m.id=t.movie_id WHERE t.id=${targetId}`)!;
    const watches = this.watches({ kind: "movie", tmdbId: movie.tmdbId })
      .filter(({watch}) => !audience.deferred.has(watch.userId));
    const now = new Date().toISOString();
    this.announce(audience, { title: "Movie available in Plex", message: movie.title },
      [{ item:"movie:" + targetId, title:movie.title, watchers:watches.map(w => w.watch.userId) }],now);
    this.consumeWatches(watches.map(w => w.key), [], now);
  }

  /** Match newly verified episodes to exact request membership and to explicit, entry-scoped watches. */
  tvPublished(targetId: number, audience: Audience, episodeIds: number[]) {
    if (!episodeIds.length) return;
    const ids = JSON.stringify(episodeIds);
    const entry = typedGet(this.db, sql<{ id: number; tmdbId: number | null; title: string }>`SELECT e.id,
      json_extract(e.metadata_json,'$.tmdbId') AS tmdbId,json_extract(e.metadata_json,'$.title') AS title
      FROM ${sql.raw(publicationSql().tvPolicies)} t JOIN tv_entries e ON e.id=t.entry_id WHERE t.id=${targetId}`)!;
    const episodes = typedAll(this.db, sql<{ id: number; title: string; season: number; number: number }>`
      SELECT e.id,json_extract(e.metadata_json,'$.title') AS title,n.season,n.episode AS number
      FROM tv_episode_numbering n JOIN tv_episodes e ON e.id=n.episode_id JOIN json_each(${ids}) ids ON ids.value=e.id
      WHERE n.entry_id=${entry.id} AND n.scheme='tvdb:aired' AND n.season IS NOT NULL AND n.episode IS NOT NULL
    `);

    const byId = new Map(episodes.map(ep => {
      const code = `S${String(ep.season).padStart(2, "0")}E${String(ep.number).padStart(2, "0")}`;
      return [ep.id, {
        item:`tv:${targetId}:${ep.id}`, watchers:new Array<number>(),
        title: entry.title, episode: ep.title ? `${code}: ${ep.title}` : code,
      }] as const;
    }));
    const now = new Date().toISOString();
    const remove: string[] = [], updates: WatchUpdate[] = [];
    for (const { key, watch } of entry.tmdbId ? this.watches({ kind: "tv", tmdbId: entry.tmdbId }) : []) {
      if (watch.tv?.entryId !== entry.id || audience.deferred.has(watch.userId)) continue;
      const remaining = watch.tv.episodeIds.filter(id => {
        const episode = byId.get(id);
        episode?.watchers.push(watch.userId);
        return !episode;
      });
      if (!remaining.length) remove.push(key);
      else if (remaining.length < watch.tv.episodeIds.length) updates.push({ key, watch: { ...watch, tv: { entryId: entry.id, episodeIds: remaining } } });
    }
    if (byId.size) {
      const episodes = [...byId.values()].map(ep => ep.episode).sort();
      const listed = episodes.slice(0, 5).join(", ");
      const more = episodes.length > 5 ? ` (+${episodes.length - 5} more)` : "";
      this.announce(audience, {
        title: "TV available in Plex", message: `${entry.title}: ${listed}${more}`,
      }, [...byId.values()], now);
    }
    this.consumeWatches(remove, updates, now);
  }
}
