import type { Database } from "bun:sqlite";
import { directSuspensions } from "@podible/lifecycle/schema";

// Project the current intent, not the state at conversion time. Neither
// withdrawing demand nor observing a missing file constitutes an eviction.
export function installCatalogSuspensions(db: Database) {
  db.exec(`
    CREATE INDEX lifecycle_movie_suspensions ON retention_resources('movie:' || resource_id)
      WHERE namespace='movie-target' AND desired_presence='evicted';
    DROP VIEW IF EXISTS lifecycle_suspensions;
    CREATE VIEW lifecycle_suspensions AS
      ${directSuspensions}
      UNION ALL
      SELECT 'movie:' || resource_id FROM retention_resources
      WHERE namespace='movie-target' AND desired_presence='evicted'
      UNION ALL
      SELECT i.item_id FROM lifecycle_tv_items i JOIN retention_resources r
        ON r.namespace='tv-target' AND r.resource_id=CAST(i.target_id AS TEXT)
      WHERE r.desired_presence='evicted'
      UNION ALL
      SELECT i.item_id FROM lifecycle_tv_items i JOIN tv_episode_absences a
        ON a.target_id=i.target_id AND a.episode_id=i.episode_id;
  `);
}
