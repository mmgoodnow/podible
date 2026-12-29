import type { Database } from "bun:sqlite";
import { sql, typedAll, type RawBuilder } from "@podible/database";
import type { FamilyIdentity } from "@podible/application/formats";
import { verifiedSelection } from "./availability";
import { eligibleBooks, verifiedBookEditions } from "./book-editions";
import { requestReads } from "./request-reads";

type Selection = { limit?: number; cursor?: number } | { workId: string; itemId?: string };
type Row = {
  workId: string; itemId: string; title: string | null; itemTitle: string | null; position: number | null;
  claims: string; files: string; page: number;
};

// Book eligibility (complete containers, playable MIME and edition selection)
// is additional to the same sealed publication evidence used by every family.
export function publishedBookEditions(db: Database, binding: FamilyIdentity<"book">) {
  return eligibleBooks(verifiedSelection(db, binding));
}

export function playbackEditions(db: Database, binding: FamilyIdentity<"book">, ids: readonly number[]) {
  const books = verifiedBookEditions(db, binding, ids);
  const audio = [...books.values()].flatMap(({ options }) => options
    .filter(option => option.manifestation.kind === "audio").map(option => option.manifestation.id));
  const evidence = new Map(typedAll(db, sql<{ id: number; path: string | null; edition: string | null }>`
    SELECT m.id,t.transcript_path AS path,r.version->'$.edition' AS edition
    FROM manifestation_keys m
    LEFT JOIN manifestation_transcripts t ON t.manifestation_id=m.id AND t.status='succeeded'
    LEFT JOIN lifecycle_playback_records r ON r.version_id=m.version_id AND r.item_id='audio:'||m.book_id
    WHERE m.id IN (SELECT value FROM json_each(${JSON.stringify(audio)}))`).map(row => [row.id, row]));
  return {
    assets: { editions: (bookId: number) => books.get(bookId)! },
    chapters: { transcript(id: number) {
      const path = evidence.get(id)?.path;
      return path ? { status: "succeeded", transcript_path: path } : null;
    } },
    recording(id: number): unknown {
      const edition = evidence.get(id)?.edition;
      return edition ? JSON.parse(edition) : [];
    },
  };
}

type Evidence = {
  metadata: RawBuilder<unknown>;
  labels: RawBuilder<unknown>;
  claims: RawBuilder<unknown>;
  publications: RawBuilder<unknown>;
};

// No adapter chooses a viewer, a page, a request scope or the files to disclose.
const evidence: Record<FamilyIdentity["adapter"], (publications: RawBuilder<unknown>) => Evidence> = {
  book: publications => ({
    metadata: sql`JOIN books b ON i.work_id='book:' || b.id`,
    labels: sql`b.title,i.format AS itemTitle,(i.format='ebook') AS position`,
    claims: sql`JOIN ${sql.raw(requestReads.book)} r ON 'book:' || r.id=d.id AND r.book_id=b.id AND r.user_id=d.user_id`,
    publications: eligibleBooks(publications),
  }),
  movie: publications => ({
    metadata: sql`JOIN movie_target_keys t ON t.scope=i.id AND t.policy_key=i.policy_key AND i.format='movie'
      JOIN movies m ON m.id=t.movie_id AND i.work_id='movie:' || m.id`,
    labels: sql`m.metadata_json ->> '$.title' AS title,
      coalesce((p.facts_json ->> '$.height') || 'p','Movie') AS itemTitle,0 AS position`,
    claims: sql`JOIN ${sql.raw(requestReads.movieClaims)} r ON 'movie:' || r.id=d.id AND r.target_id=t.id AND r.user_id=d.user_id`,
    publications,
  }),
  tv: publications => ({
    metadata: sql`JOIN lifecycle_tv_items t ON t.item_id=i.id
      JOIN tv_target_keys k ON k.id=t.target_id AND k.entry_id=t.entry_id AND k.policy_key=i.policy_key
        AND i.format='tv' AND i.id=k.scope || ':' || t.episode_id
      JOIN tv_entries e ON e.id=t.entry_id AND i.work_id='tv:' || e.id
      JOIN tv_episodes ep ON ep.id=t.episode_id
      LEFT JOIN tv_episode_numbering n ON n.entry_id=e.id AND n.episode_id=ep.id AND n.scheme='tvdb:aired'`,
    labels: sql`e.metadata_json ->> '$.title' AS title,ep.metadata_json ->> '$.title' AS itemTitle,
      dense_rank() OVER (PARTITION BY e.id ORDER BY n.season,n.episode,ep.id)-1 AS position`,
    claims: sql`JOIN ${sql.raw(requestReads.tvClaims)} r ON 'tv:' || r.id=d.id AND r.target_id=t.target_id AND r.user_id=d.user_id
      JOIN ${sql.raw(requestReads.wanted)} a ON a.request_id=r.id AND a.episode_id=t.episode_id`,
    publications,
  }),
  ordered: publications => ({
    metadata: sql``,
    labels: sql`NULL AS title,NULL AS itemTitle,NULL AS position`,
    claims: sql``,
    publications,
  }),
};

export function librarySelections(db: Database, binding: FamilyIdentity, user: number, input: Selection, mine: boolean) {
  const publications = verifiedSelection(db, binding);
  const source = evidence[binding.adapter](publications);
  const detail = "workId" in input;
  const offset = detail ? 0 : input.cursor ?? 0;
  const end = offset + (detail ? 1 : input.limit ?? 50);
  const item = detail && input.itemId !== undefined ? sql`AND itemId=${input.itemId}` : sql``;
  const visible = mine ? sql`claims<>'[]'` : detail ? sql`version_id IS NOT NULL OR claims<>'[]'` : sql`version_id IS NOT NULL`;
  // Page whole works. Scope disclosure before calling a linked catalog: any
  // viewer can see published items, only the requester sees pending ones.
  const rows = typedAll(db, sql<Row>`
    WITH items AS (
      SELECT i.work_id AS workId,i.id AS itemId,${source.labels},p.version_id,
        (SELECT json_group_array(d.id ORDER BY d.id) FROM lifecycle_demands d ${source.claims}
          WHERE d.item_id=i.id AND d.user_id=${user} AND d.withdrawn_at IS NULL) AS claims
      FROM lifecycle_works w JOIN lifecycle_items i ON w.id=i.work_id ${source.metadata}
      LEFT JOIN ${source.publications} p ON p.item_id=i.id
      WHERE w.family=${binding.storageFamily} AND i.format IN (SELECT value FROM json_each(${JSON.stringify(binding.formats)}))
        ${detail ? sql`AND i.work_id=${input.workId}` : sql``}
    ), visible AS (
      SELECT *,dense_rank() OVER (ORDER BY workId) AS page FROM items
      WHERE (${visible}) ${item}
    )
    SELECT *, (SELECT json_group_array(f.file_id ORDER BY f.sequence) FROM lifecycle_version_files f
      WHERE f.version_id=v.version_id AND f.item_id=v.itemId) AS files
    FROM visible v WHERE page>${offset} AND page<=${end + 1} ORDER BY page,itemId`);
  const references = new Map<string, number>();
  const entries = rows.flatMap(({ workId, itemId, title, itemTitle, position, files, claims, page }) => {
    if (page > end) return [];
    const label = title === null || itemTitle === null || position === null ? null : { title, itemTitle, position };
    // Equality within this response conveys sharing without disclosing inventory keys.
    const ids: string[] = JSON.parse(files);
    return [{ workId, itemId, label, requestIds: JSON.parse(claims) as string[], files: ids.map(id => {
      if (!references.has(id)) references.set(id, references.size + 1);
      return references.get(id)!;
    }) }];
  });
  return { entries, nextCursor: rows.at(-1)?.page === end + 1 ? end : undefined };
}
