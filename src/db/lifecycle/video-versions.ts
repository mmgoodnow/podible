import { dbSql, typedGet, typedRun, sql } from "@podible/database";
import { videoFactsSchema, videoProfile, videoTerms } from "@podible/video/quality";
import { playbackRecord } from "./playback-record";
import { DemandStore, VersionStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";

type Video = "movie" | "tv";

// Catalog facts do not require an acquisition, job or active publication.
export function videoVersionKeys<K extends Video>(db: Database, kind: K) {
  return `${kind}_version_keys` as const;
}

// Translate both ends of the lifecycle link through the existing catalog
// keys. The numeric lookup is only an index hint in the reverse direction;
// require an exact round trip so malformed IDs cannot alias a real one.
export function versionHistory(kind: Video) {
  return `(SELECT k.id AS version_id,a.id AS acquisition_id,v.created_at,v.id AS storage_id
    FROM lifecycle_versions v JOIN ${kind}_version_keys k ON k.version_id=v.id
    JOIN ${kind}_attempt_keys a ON v.acquisition_id='${kind}:' || a.id
      AND a.id=CAST(substr(v.acquisition_id,${kind.length+2}) AS INTEGER)
    WHERE v.acquisition_id GLOB '${kind}:*')`;
}

// Keep questionable history visible for repair. Only offer a version for
// publication or reuse when its recording attempt agrees with the files.
export function attributedVideoVersions(db: Database, kind: Video) {
  // Another policy can share an episode, but every item still needs its
  // own exact mapping. An inner join would silently shrink the pack.
  const coverage = kind === "tv" ? `LEFT JOIN lifecycle_tv_items i ON i.item_id=f.item_id
    AND i.item_id='tv:' || i.target_id || ':' || i.episode_id` : "";
  return `(SELECT h.* FROM ${versionHistory(kind)} h
    WHERE NOT EXISTS (SELECT 1 FROM lifecycle_version_files f
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      LEFT JOIN managed_content_file_keys k ON k.inventory_id=f.file_id
      LEFT JOIN lifecycle_files inventory ON inventory.id=f.file_id
      ${coverage}
      WHERE f.version_id=h.storage_id AND (s.acquisition_id IS NOT ('${kind}:' || h.acquisition_id)
        ${kind === "tv" ? "OR i.item_id IS NULL" : ""}
        OR k.id IS NULL OR inventory.id IS NULL)))`;
}

// Existing targets keep the user's selected policy. Return only the
// interpretation of the stored facts. The engine decides whether a request
// still needs work, including when the evidence is incomplete.
export function moviePlayback(db:Database, target:number) {
  const row = typedGet(db, sql<{policy_json:string; facts_json:string; active:string; publisher:string|null; item:string}>`
    SELECT t.policy_json,v.facts_json,p.version_id AS active,p.publisher_id AS publisher,p.item_id AS item
    FROM movie_target_keys t
    JOIN lifecycle_publications p ON p.item_id=t.scope AND p.status='active'
    JOIN movie_version_keys v ON v.version_id=p.version_id AND v.movie_id=t.movie_id
    JOIN ${sql.raw(attributedVideoVersions(db,"movie"))} h ON h.version_id=v.id
    WHERE t.id=${target}`);
  if (!row) return null;
  const facts = videoFactsSchema.parse(JSON.parse(row.facts_json));
  let evidence: "candidate" | "published-without-source" = "candidate";
  if (!facts.source && row.publisher) {
    try {
      const { proof } = playbackRecord(db, { ...row, publisher:row.publisher });
      if (row.active === "movie:" + proof.output.id) evidence = "published-without-source";
    } catch (error) {
      if (!(error instanceof Error) || error.name === "SQLiteError") throw error;
      return null;
    }
  }
  return { profile:videoProfile(JSON.parse(row.policy_json), evidence), terms:videoTerms(facts) };
}

export function recordMovieVersion(db: Database, target: { id: number; movie_id: number },
  acquisitionId: number, facts: string, createdAt: string, files: { id: string }[]) {
  const { id } = typedGet(db, dbSql.insertInto("movie_version_keys").values({ movie_id: target.movie_id, facts_json: facts }).returning("id"))!;
  new VersionStore(db).record({
    id: "movie:" + id, acquisitionId: "movie:" + acquisitionId, createdAt,
    items: [{ itemId: "movie:" + target.id, files: files.map((file, sequence) => ({ id: "managed:" + file.id, sequence })) }],
  });
  return id;
}

export function recordTvVersion(db: Database, target: { id: number; entry_id: number },
  acquisitionId: number, facts: string, createdAt: string, files: { id: string; episodeIds: number[]; part?: number }[]) {
  const { id } = typedGet(db, dbSql.insertInto("tv_version_keys")
    .values({ target_id: target.id, entry_id: target.entry_id, facts_json: facts }).returning("id"))!;
  const coverage = new Map<number, { id: string; sequence: number; part?: number }[]>();
  for (const [sequence, file] of files.entries()) {
    for (const episode of file.episodeIds) {
      let members = coverage.get(episode);
      if (!members) coverage.set(episode, members = []);
      members.push({ id: "managed:" + file.id, sequence, part: file.part });
    }
  }

  // A pack can include catalog episodes outside the request. Register their
  // identity without adding claims or changing existing eviction state.
  const demand = new DemandStore(db);
  const owner = typedGet(db, dbSql.selectFrom("tv_target_keys").select("policy_key").where("id", "=", target.id).where("entry_id", "=", target.entry_id));
  if (!owner) throw new Error("TV version identity changed");
  const items = Array.from(coverage, ([episode, members]) => {
    const itemId = `tv:${target.id}:${episode}`;
    demand.identify("tv:" + target.entry_id,{id:itemId, format:"tv", policyKey:owner.policy_key});
    typedRun(db, dbSql.insertInto("lifecycle_tv_items")
      .values({ item_id: itemId, target_id: target.id, entry_id: target.entry_id, episode_id: episode })
      .onConflict(c => c.column("item_id").doNothing()));
    return { itemId, files: members };
  });
  new VersionStore(db).record({ id: "tv:" + id, acquisitionId: "tv:" + acquisitionId, createdAt, items });
  return id;
}
