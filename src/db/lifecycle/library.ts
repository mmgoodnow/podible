import type { Database } from "bun:sqlite";
import { sql, typedAll, type RawBuilder } from "@podible/database";
import { verifiedItems } from "./availability";
import { publishedBooks, readBookEditions } from "./book-editions";
import { availableEpisodes, movieAvailability } from "./publication-reads";
import { requestReads } from "./request-reads";

type Selection = { limit?: number; cursor?: number } | { workId: string; itemId?: string };
type Row = {
  workId: string; itemId: string; title: string | null; itemTitle: string | null; position: number | null;
  claims: string; files: string; page: number;
};

// Book eligibility (complete containers, playable MIME and edition selection)
// is additional to the same sealed publication evidence used by every family.
const bookSelections = sql`(SELECT p.item_id,p.version_id,k.book_id,k.kind,k.id FROM ${sql.raw(verifiedItems)} p
  JOIN manifestation_keys k ON k.version_id=p.version_id
  JOIN lifecycle_items i ON i.id=p.item_id AND i.work_id='book:' || k.book_id AND i.format=k.kind
  WHERE i.id=k.kind || ':' || k.book_id OR i.id=k.kind || ':' || k.book_id || ':' || i.policy_key)`;

export function playbackEditions(db: Database, bookId: number) {
  const { audio, ebookAsset, options } = readBookEditions(db, bookId);
  if (!options.length) return { audio, ebookAsset, options };
  // Explicit alternate editions need intact files but not the default slot.
  const sealed = typedAll(db, sql<{ id: number; selected: number }>`
    SELECT k.id,EXISTS (SELECT 1 FROM ${bookSelections} p
      WHERE p.id=k.id AND p.item_id=k.kind || ':' || k.book_id) AS selected
    FROM manifestation_keys k
    JOIN lifecycle_versions v ON v.id=k.version_id AND v.file_manifest IS NOT NULL
    WHERE k.book_id=${bookId}`);
  return {
    audio: sealed.some(row => row.selected && row.id === audio?.manifestation.id) ? audio : null,
    ebookAsset: sealed.some(row => row.selected && row.id === ebookAsset?.manifestation_id) ? ebookAsset : null,
    options: options.filter(option => sealed.some(row => row.id === option.manifestation.id)),
  };
}

export function librarySelections(db: Database) {
  function select(stored: string, columns: RawBuilder<unknown>, joins: RawBuilder<unknown>, claim = sql``) {
    return (user: number, input: Selection, mine: boolean) => read(db, sql`
      SELECT i.work_id AS workId,i.id AS itemId,${columns},
        (SELECT json_group_array(d.id ORDER BY d.id) FROM lifecycle_demands d ${claim}
          WHERE d.item_id=i.id AND d.user_id=${user} AND d.withdrawn_at IS NULL) AS claims
      FROM lifecycle_works w JOIN lifecycle_items i ON w.id=i.work_id ${joins}
      WHERE w.family=${stored} ${"workId" in input ? sql`AND i.work_id=${input.workId}` : sql``}`, input, mine);
  }
  return {
    books: select("books",
      sql`b.title,i.format AS itemTitle,(i.format='ebook') AS position,p.version_id`,
      sql`JOIN books b ON i.work_id='book:' || b.id
        LEFT JOIN (${bookSelections} p JOIN (${sql.raw(publishedBooks(db))}) pub
          ON pub.book_id=p.book_id AND pub.kind=p.kind) ON p.item_id=i.id`,
      sql`JOIN ${sql.raw(requestReads.book)} r ON 'book:' || r.id=d.id AND r.book_id=b.id AND r.user_id=d.user_id`),
    movies: select("movies",
      sql`m.metadata_json ->> '$.title' AS title,coalesce(p.facts_json ->> '$.height' || 'p','Movie') AS itemTitle,
        0 AS position,'movie:' || p.active_version_id AS version_id`,
      sql`JOIN ${sql.raw(movieAvailability(db))} p ON i.id='movie:' || p.id
        JOIN movies m ON m.id=p.movie_id AND i.work_id='movie:' || m.id`,
      sql`JOIN ${sql.raw(requestReads.movieClaims)} r ON 'movie:' || r.id=d.id AND r.target_id=p.id AND r.user_id=d.user_id`),
    tv: select("tv",
      sql`e.metadata_json ->> '$.title' AS title,ep.metadata_json ->> '$.title' AS itemTitle,
        dense_rank() OVER (PARTITION BY e.id ORDER BY n.season,n.episode,ep.id)-1 AS position,
        'tv:' || p.version_id AS version_id`,
      sql`JOIN lifecycle_tv_items t ON t.item_id=i.id
        JOIN tv_entries e ON e.id=t.entry_id AND i.work_id='tv:' || e.id
        JOIN tv_episodes ep ON ep.id=t.episode_id
        LEFT JOIN tv_episode_numbering n ON n.entry_id=e.id AND n.episode_id=ep.id AND n.scheme='tvdb:aired'
        LEFT JOIN ${sql.raw(availableEpisodes(db))} p ON p.target_id=t.target_id AND p.episode_id=t.episode_id AND p.entry_id=e.id`,
      sql`JOIN ${sql.raw(requestReads.tvClaims)} r ON 'tv:' || r.id=d.id AND r.target_id=t.target_id AND r.user_id=d.user_id
        JOIN ${sql.raw(requestReads.wanted)} a ON a.request_id=r.id AND a.episode_id=t.episode_id`),
    ordered: (family: string) => select(family,
      sql`NULL AS title,NULL AS itemTitle,NULL AS position,p.version_id`,
      sql`LEFT JOIN ${sql.raw(verifiedItems)} p ON p.item_id=i.id`),
  };
}

function read(db: Database, items: RawBuilder<unknown>, input: Selection, mine: boolean) {
  const detail = "workId" in input;
  const offset = detail ? 0 : input.cursor ?? 0;
  const end = offset + (detail ? 1 : input.limit ?? 50);
  const item = detail && input.itemId !== undefined ? sql`AND itemId=${input.itemId}` : sql``;
  const visible = mine ? sql`claims<>'[]'` : detail ? sql`version_id IS NOT NULL OR claims<>'[]'` : sql`version_id IS NOT NULL`;
  // Page whole works. Scope disclosure before calling a linked catalog: any
  // viewer can see published items, only the requester sees pending ones.
  const rows = typedAll(db, sql<Row>`
    WITH items AS (${items}), visible AS (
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
