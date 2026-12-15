import { VersionStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import type { TvContentFile, TvTarget } from "../../tv/types";

/** After importVersions and before creating the publication views. */
export function migrateVideoVersions(db: Database) {
  if (!db.inTransaction) throw new Error("Video version migration requires a transaction");
  db.exec(`
    DROP TABLE tv_version_file_episodes;
    DROP TABLE tv_version_files;
    DROP TABLE movie_version_files;
    CREATE UNIQUE INDEX lifecycle_video_version_attempt ON lifecycle_versions(acquisition_id)
      WHERE acquisition_id GLOB 'movie:*' OR acquisition_id GLOB 'tv:*';
  `);

  // Rename first to retarget inbound FKs. Rebuild to remove the inline
  // acquisition constraints, keeping even previously deleted IDs reserved.
  for (const kind of ["movie", "tv"]) {
    const movie = kind === "movie";
    const keys = kind + "_version_keys";
    const columns = movie ? "movie_id" : "target_id,entry_id";
    db.exec(`
      ALTER TABLE ${kind}_versions RENAME TO ${keys};
      CREATE TABLE new_${keys}(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ${movie ? "movie_id INTEGER NOT NULL REFERENCES movies(id)" : "target_id INTEGER NOT NULL, entry_id INTEGER NOT NULL"},
        facts_json TEXT NOT NULL,
        version_id TEXT AS ('${kind}:' || id) UNIQUE
          REFERENCES lifecycle_versions(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
        ${movie ? "" : `, UNIQUE(id,entry_id), UNIQUE(id,target_id),
          FOREIGN KEY(target_id,entry_id) REFERENCES tv_target_keys(id,entry_id)`}
      );
      INSERT INTO new_${keys}(id,${columns},facts_json) SELECT id,${columns},facts_json FROM ${keys};
      UPDATE sqlite_sequence SET seq=(SELECT seq FROM sqlite_sequence WHERE name='${keys}')
        WHERE name='new_${keys}' AND EXISTS(SELECT 1 FROM sqlite_sequence WHERE name='${keys}');
      DROP TABLE ${keys};
      ALTER TABLE new_${keys} RENAME TO ${keys};
      CREATE VIEW ${kind}_versions AS
        SELECT k.id,${movie ? "k.movie_id" : "k.entry_id,k.target_id"},a.id AS acquisition_id,k.facts_json,v.created_at
        FROM ${keys} k JOIN lifecycle_versions v ON v.id=k.version_id
        -- Remove TEXT affinity to use the attempt key expression index.
        JOIN ${kind}_attempt_keys a ON '${kind}:' || a.id=+v.acquisition_id
        WHERE v.acquisition_id GLOB '${kind}:*';

      -- Membership is per item, but the original file order is per version.
      CREATE VIEW ${kind}_version_files AS
        SELECT DISTINCT k.id AS version_id,${movie ? "" : "k.entry_id,"}m.id AS file_id,f.sequence
        FROM ${keys} k JOIN lifecycle_version_files f ON f.version_id=k.version_id
        JOIN managed_content_file_keys m ON m.inventory_id=f.file_id;
    `);
  }
  db.exec(`
    CREATE VIEW tv_version_file_episodes AS
      SELECT k.id AS version_id,m.id AS file_id,k.entry_id,i.episode_id
      FROM tv_version_keys k JOIN lifecycle_version_files f ON f.version_id=k.version_id
      JOIN managed_content_file_keys m ON m.inventory_id=f.file_id
      JOIN lifecycle_tv_items i ON i.item_id=f.item_id AND i.target_id=k.target_id AND i.entry_id=k.entry_id;
  `);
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
  const items = Array.from(coverage, ([episode, members]) => {
    const itemId = `tv:${target.id}:${episode}`;
    db.query(`INSERT INTO lifecycle_items(id,work_id,format,policy_key)
      SELECT ?,'tv:' || entry_id,'tv',policy_key FROM tv_targets WHERE id=?
      ON CONFLICT(id) DO NOTHING`).run(itemId, target.id);
    db.query(`INSERT INTO lifecycle_tv_items(item_id,target_id,entry_id,episode_id)
      VALUES(?,?,?,?) ON CONFLICT(item_id) DO NOTHING`).run(itemId, target.id, target.entry_id, episode);
    return { itemId, files: members };
  });
  new VersionStore(db).record({ id: "tv:" + id, acquisitionId: "tv:" + acquisitionId, createdAt, items });
  return id;
}
