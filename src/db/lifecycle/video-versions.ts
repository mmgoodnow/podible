import { evaluateVideoQuality, videoFactsSchema, videoQualityPolicySchema } from "@podible/video/quality";
import { DemandStore, VersionStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import type { TvContentFile, TvTarget } from "../../tv/types";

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

export function satisfactoryMovie(db:Database, target:number) {
  const row = db.query<{policy_json:string;facts_json:string},[number]>(`
    SELECT t.policy_json,v.facts_json FROM movie_target_keys t
    JOIN lifecycle_publications p ON p.item_id=t.scope AND p.status='active'
    JOIN movie_version_keys v ON v.version_id=p.version_id AND v.movie_id=t.movie_id
    JOIN ${attributedVideoVersions(db,"movie")} h ON h.version_id=v.id
    WHERE t.id=?`).get(target);
  return !!row && evaluateVideoQuality(videoQualityPolicySchema.parse(JSON.parse(row.policy_json)),
    videoFactsSchema.parse(JSON.parse(row.facts_json))).eligibility==="eligible";
}

export function recordMovieVersion(db: Database, target: { id: number; movie_id: number },
  acquisitionId: number, facts: string, createdAt: string, files: { id: string }[]) {
  const { id } = db.query<{ id: number }, [number, string]>(
    "INSERT INTO movie_version_keys(movie_id,facts_json) VALUES(?,?) RETURNING id"
  ).get(target.movie_id, facts)!;
  new VersionStore(db).record({
    id: "movie:" + id, acquisitionId: "movie:" + acquisitionId, createdAt,
    items: [{ itemId: "movie:" + target.id, files: files.map((file, sequence) => ({ id: "managed:" + file.id, sequence })) }],
  });
  return id;
}

export function recordTvVersion(db: Database, target: TvTarget, acquisitionId: number,
  facts: string, createdAt: string, files: TvContentFile[]) {
  const { id } = db.query<{ id: number }, [number, number, string]>(
    "INSERT INTO tv_version_keys(target_id,entry_id,facts_json) VALUES(?,?,?) RETURNING id"
  ).get(target.id, target.entry_id, facts)!;
  const coverage = new Map<number, { id: string; sequence: number }[]>();
  for (const [sequence, file] of files.entries()) {
    for (const episode of file.episodeIds) {
      let members = coverage.get(episode);
      if (!members) coverage.set(episode, members = []);
      members.push({ id: "managed:" + file.id, sequence });
    }
  }

  // A pack can include catalog episodes outside the request. Register their
  // identity without adding claims or changing existing eviction state.
  const demand = new DemandStore(db);
  const owner = db.query<{policy_key:string},[number,number]>(
    "SELECT policy_key FROM tv_target_keys WHERE id=? AND entry_id=?").get(target.id,target.entry_id);
  if (!owner) throw new Error("TV version identity changed");
  const items = Array.from(coverage, ([episode, members]) => {
    const itemId = `tv:${target.id}:${episode}`;
    demand.identify("tv:" + target.entry_id,{id:itemId, format:"tv", policyKey:owner.policy_key});
    db.query(`INSERT INTO lifecycle_tv_items(item_id,target_id,entry_id,episode_id)
      VALUES(?,?,?,?) ON CONFLICT(item_id) DO NOTHING`).run(itemId, target.id, target.entry_id, episode);
    return { itemId, files: members };
  });
  new VersionStore(db).record({ id: "tv:" + id, acquisitionId: "tv:" + acquisitionId, createdAt, items });
  return id;
}
