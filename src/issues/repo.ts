import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import { createHash } from "node:crypto";
import { videoMembers } from "../db/lifecycle/video-members";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { requestReads } from "../db/lifecycle/request-reads";
import type { Database } from "bun:sqlite";
import type { JobRow } from "../app-types";
import { immediateTransaction } from "../db-transaction";
import { issueCopy, screenIssueAssessmentSchema, screenIssueEvidenceSchema, type CreateScreenIssue, type ListScreenIssues,
  type ScreenIssue, type ScreenIssueAssessment, type ScreenIssueFinding, type ScreenIssueInboxPage, type ScreenIssuePage } from "./contracts";

type SubjectRow = { id: number; title: string; visible: 0 | 1 };
type ReportRow = {
  id: number; tmdbId: number | null; entryId: number | null; episodeId: number | null;
  title: string; episodeTitle: string | null; category: ScreenIssue["category"];
  description: string; finding: ScreenIssueFinding; createdAt: string;
  assessmentJson?: string | null;
  copyJson: string | null;
};
const assessmentPrefix = "screen-issue-assessment:v1:";
const copyPrefix = "screen-issue-copy:v1:";

function reference(media:"movie"|"tv",versionId:number,label:string,episodeId?:number) {
  const key=createHash("sha256").update([media,versionId,episodeId].join(":")).digest("hex").slice(0,32);
  return {versionId,key,label:label+" #"+key.slice(0,6)};
}

const publishedMovie = sql`t.active_version_id IS NOT NULL`;

function readAssessment(json: string | null | undefined): ScreenIssueAssessment | null {
  if (!json) return null;
  try { return screenIssueAssessmentSchema.safeParse(JSON.parse(json)).data ?? null; }
  catch { return null; }
}

function copyView(copy: { repairQueued?: boolean }) {
  return { copy: issueCopy.parse(copy), ...(copy.repairQueued && { repairQueued: true as const }) };
}

function view(row: ReportRow): ScreenIssue {
  return {
    id: row.id, subject: row.entryId === null ? { media: "movie", tmdbId: row.tmdbId! }
      : { media: "tv", entryId: row.entryId, ...(row.episodeId === null ? {} : { episodeId: row.episodeId }) },
    title: row.title, episodeTitle: row.episodeTitle, category: row.category, description: row.description,
    ...(row.copyJson && copyView(JSON.parse(row.copyJson))),
    status: "open", createdAt: row.createdAt, triage: { finding: row.finding, checkedAt: row.createdAt },
  };
}

export class ScreenIssuesRepo {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void) {}

  private copies(subject: CreateScreenIssue["subject"]) {
    const {movies,episodes}=publicationSql();
    if (subject.media==="movie") {
      return typedAll(this.db, sql<{versionId:number;height:number|null;cut:string|null}>`SELECT DISTINCT v.id AS versionId,json_extract(v.facts_json,'$.height') AS height,
          json_extract(v.facts_json,'$.cut') AS cut
        FROM ${sql.raw(movies)} t JOIN movies m ON m.id=t.movie_id JOIN movie_version_keys v ON v.id=t.active_version_id
        WHERE m.tmdb_id=${subject.tmdbId} ORDER BY versionId`)
        .map(({versionId,height,cut})=>reference("movie",versionId,[height && height+"p",cut].filter(Boolean).join(" ") || "Copy"));
    }
    if (!subject.episodeId) return [];
    return typedAll(this.db, sql<{versionId:number}>`SELECT DISTINCT version_id AS versionId FROM ${sql.raw(episodes)} WHERE entry_id=${subject.entryId} AND episode_id=${subject.episodeId} ORDER BY versionId`).map(({versionId})=>reference("tv",versionId,"Copy",subject.episodeId));
  }

  create(userId: number, input: CreateScreenIssue, dispatch: (reportId: number, versionId?: number) => JobRow | "repair"): ScreenIssue | null {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const { subject, category, description } = input;
      const history = requestReads;
      const title = subject.media === "movie" ? this.movie(userId, subject.tmdbId, history) : this.show(userId, subject.entryId, history);
      if (!title?.visible) return null;
      const episodeId = subject.media === "tv" ? subject.episodeId ?? null : null;
      const episode = episodeId === null ? null : typedGet(this.db, sql<{ title: string }>`SELECT json_extract(e.metadata_json,'$.title') AS title
        FROM tv_entry_episodes member JOIN tv_episodes e ON e.id=member.episode_id
        WHERE member.entry_id=${title.id} AND e.id=${episodeId} AND e.episode_key NOT LIKE 'ephemeral:%'
          AND json_extract(e.metadata_json,'$.identity.stability')='provider'
          AND EXISTS (SELECT 1 FROM tv_episode_refs r WHERE r.episode_id=e.id)`);
      if (episodeId !== null && !episode) return null;

      const copies=this.copies(subject);
      const copy=input.copyKey===undefined ? copies[0] : copies.find(c=>c.key===input.copyKey);
      if (input.copyKey===undefined ? copies.length>1 : !copy) return null;

      const finding = this.triage(userId, subject.media, title.id, episodeId, history);
      const createdAt = new Date().toISOString();
      const { id } = typedGet(this.db, dbSql.insertInto("screen_issues").values({
        user_id: userId, movie_id: subject.media === "movie" ? title.id : null,
        tv_entry_id: subject.media === "tv" ? title.id : null, tv_episode_id: episodeId,
        title: title.title, episode_title: episode?.title ?? null, category, description,
        triage_finding: finding, created_at: createdAt,
      }).returning("id"))!;
      const repairQueued = dispatch(id, category === "wrong-content" && input.copyKey ? copy?.versionId : undefined) === "repair";
      if (copy) typedRun(this.db, dbSql.insertInto("app_state").values({
        key: copyPrefix+id, value_json: JSON.stringify({ ...copy, repairQueued }), updated_at: createdAt,
      }));
      return { id, subject, ...(copy && copyView({ ...copy, repairQueued })), title: title.title, episodeTitle: episode?.title ?? null, category, description,
        status: "open", createdAt, triage: { finding, checkedAt: createdAt } };
    });
  }

  listMine(userId: number, { title, beforeId, limit }: ListScreenIssues): ScreenIssuePage {
    const { rows, nextBeforeId } = this.page(beforeId, limit, { userId, title });
    const copies=title ? this.copies(title) : [];
    return { reports: rows.map(view), nextBeforeId, ...(copies.length && {copies:copies.map(c=>issueCopy.parse(c))}) };
  }

  inbox({ beforeId, limit }: Omit<ListScreenIssues, "title">): ScreenIssueInboxPage {
    const { rows, nextBeforeId } = this.page(beforeId, limit);
    return { reports: rows.map(row => ({ ...view(row), assessment: readAssessment(row.assessmentJson) })), nextBeforeId };
  }

  private page(beforeId: number | undefined, limit: number, mine?: { userId: number; title: ListScreenIssues["title"] }) {
    let query = dbSql.selectFrom("screen_issues as i")
      .leftJoin("movies as m", "m.id", "i.movie_id")
      .leftJoin("app_state as c", join => join.on("c.key", "=", sql<string>`${copyPrefix} || i.id`))
      .select(["i.id", "m.tmdb_id as tmdbId", "i.tv_entry_id as entryId", "i.tv_episode_id as episodeId",
        "c.value_json as copyJson", "i.title", "i.episode_title as episodeTitle", "i.category", "i.description",
        "i.triage_finding as finding", "i.created_at as createdAt"])
      .$narrowType<Pick<ReportRow, "category" | "finding">>();
    if (mine) {
      query = query.where("i.user_id", "=", mine.userId);
      if (mine.title?.media === "movie") query = query.where("m.tmdb_id", "=", mine.title.tmdbId);
      if (mine.title?.media === "tv") query = query.where("i.tv_entry_id", "=", mine.title.entryId);
    }
    if (beforeId !== undefined) query = query.where("i.id", "<", beforeId);
    const rows = typedAll(this.db, query
      .$if(!mine, q => q.leftJoin("app_state as s", join => join.on("s.key", "=", sql<string>`${assessmentPrefix} || i.id`))
        .select("s.value_json as assessmentJson"))
      .orderBy("i.id", "desc").limit(limit + 1));
    return { rows: rows.slice(0, limit), nextBeforeId: rows.length > limit ? rows[limit - 1]!.id : null };
  }

  diagnosisInput(reportId: number) {
    return this.db.transaction(() => {
      const row = typedGet(this.db, dbSql.selectFrom("screen_issues as i")
        .leftJoin("app_state as s", join => join.on("s.key", "=", assessmentPrefix + reportId))
        .select(["i.user_id as userId", "i.movie_id as movieId", "i.tv_entry_id as entryId", "i.tv_episode_id as episodeId",
          "i.category", "i.triage_finding as filedFinding", "s.value_json as assessmentJson"])
        .where("i.id", "=", reportId));
      if (!row) return null;
      const saved = readAssessment(row.assessmentJson);
      if (saved) return { saved } as const;
      const media = row.movieId === null ? "tv" : "movie";
      const currentFinding = this.triage(row.userId, media, (row.movieId ?? row.entryId)!, row.episodeId);
      return { evidence: screenIssueEvidenceSchema.parse({
        scope: media === "movie" ? "movie" : row.episodeId === null ? "tv-show" : "tv-episode",
        category: row.category, filedFinding: row.filedFinding, currentFinding,
      }), checkedAt: new Date().toISOString() } as const;
    })();
  }

  saveAssessment(reportId: number, assessment: ScreenIssueAssessment): ScreenIssueAssessment | null {
    const key = `${assessmentPrefix}${reportId}`;
    return immediateTransaction(this.db, this.beforeWrite, () => {
      if (!typedGet(this.db, dbSql.selectFrom("screen_issues").select("id").where("id", "=", reportId))) return null;
      const saved = readAssessment(typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", key))?.value_json);
      if (saved) return saved;
      typedRun(this.db, dbSql.insertInto("app_state").values({
        key, value_json: JSON.stringify(screenIssueAssessmentSchema.parse(assessment)),
        updated_at: new Date().toISOString(),
      })
        .onConflict(oc => oc.column("key").doUpdateSet(eb => ({
          value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at"),
        }))));
      return assessment;
    });
  }

  private movie(userId: number, tmdbId: number, history: typeof requestReads) {
    const { movies } = publicationSql();
    return typedGet(this.db, sql<SubjectRow>`SELECT m.id,json_extract(m.metadata_json,'$.title') AS title,
      EXISTS (SELECT 1 FROM ${sql.raw(movies)} t WHERE t.movie_id=m.id AND (
        ${publishedMovie}
        OR EXISTS (SELECT 1 FROM ${sql.raw(history.movie)} r WHERE r.target_id=t.id AND r.user_id=${userId} AND r.withdrawn_at IS NULL))) AS visible
      FROM movies m WHERE m.tmdb_id=${tmdbId}`);
  }

  private show(userId: number, entryId: number, history: typeof requestReads) {
    const { tvPolicies, episodes } = publicationSql();
    return typedGet(this.db, sql<SubjectRow>`SELECT e.id,json_extract(e.metadata_json,'$.title') AS title,
      EXISTS (SELECT 1 FROM ${sql.raw(tvPolicies)} t WHERE t.entry_id=e.id AND (
        EXISTS (SELECT 1 FROM ${sql.raw(episodes)} a WHERE a.target_id=t.id AND a.entry_id=e.id)
        OR EXISTS (SELECT 1 FROM ${sql.raw(history.tv)} r WHERE r.target_id=t.id AND r.user_id=${userId} AND r.withdrawn_at IS NULL))) AS visible
      FROM tv_entries e WHERE e.id=${entryId} AND EXISTS (SELECT 1 FROM tv_entry_refs r WHERE r.entry_id=e.id)`);
  }

  // Read only the committed publication projection, never Plex, the filesystem, or the report text.
  private triage(userId: number, media: "movie" | "tv", titleId: number, episodeId: number | null,
    history = requestReads): ScreenIssueFinding {
    const publication = publicationSql();
    const published = media === "movie"
      ? typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(publication.movies)} t WHERE t.movie_id=${titleId} AND ${publishedMovie} LIMIT 1`)
      : typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(publication.episodes)} a WHERE a.entry_id=${titleId} AND (${episodeId} IS NULL OR a.episode_id=${episodeId}) LIMIT 1`);
    if (published) return "publication-recorded";

    // Loss recovery clears active selection. Consult historical markers only for the reporter's own active request.
    const lost = media === "movie"
      ? typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(publication.moviePolicies)} t JOIN media_content_losses l ON l.namespace='movie-target' AND l.target_id=t.id
          WHERE t.movie_id=${titleId} AND EXISTS (SELECT 1 FROM ${sql.raw(history.movie)} r WHERE r.target_id=t.id AND r.user_id=${userId} AND r.withdrawn_at IS NULL)
          LIMIT 1`)
      : typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(publication.tvPolicies)} t JOIN media_content_losses l ON l.namespace='tv-target' AND l.target_id=t.id
          WHERE t.entry_id=${titleId} AND EXISTS (
            SELECT 1 FROM ${sql.raw(history.tv)} r JOIN ${sql.raw(history.wanted)} ep ON ep.request_id=r.id AND ep.entry_id=t.entry_id
            WHERE r.target_id=t.id AND r.user_id=${userId} AND r.withdrawn_at IS NULL AND (${episodeId} IS NULL OR ep.episode_id=${episodeId})
              AND EXISTS (SELECT 1 FROM tv_version_keys v
                JOIN ${sql.raw(videoMembers(this.db,"tv"))} f ON f.version_id=v.id
                WHERE v.target_id=t.id AND f.entry_id=t.entry_id AND f.file_id=l.file_id AND f.episode_id=ep.episode_id))
          LIMIT 1`);
    return lost ? "content-loss-recorded" : "no-publication-recorded";
  }
}
