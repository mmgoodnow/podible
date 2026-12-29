import type { Database } from "bun:sqlite";
import { sql, type RawBuilder } from "@podible/database";
import { requireFamilyIdentity, type FamilyIdentity } from "@podible/application/formats";
import { fileManifest, lostVersionFiles } from "@podible/lifecycle/store";
import { tvEpisodeMember } from "./video-members";
import { attributedVideoVersions } from "./video-versions";

// Presentation only. Writers must still see a damaged incumbent and its fence.
function verifiedItems(binding: FamilyIdentity, alternates: boolean) {
  const { storageFamily, formats } = requireFamilyIdentity(binding);
  return sql`(SELECT m.item_id,m.version_id,i.work_id,i.format,i.policy_key,p.item_id IS NOT NULL AS active
  FROM lifecycle_version_items m
  JOIN lifecycle_versions v ON v.id=m.version_id
  ${alternates ? sql`LEFT JOIN` : sql`JOIN`} lifecycle_publications p
    ON p.item_id=m.item_id AND p.version_id=m.version_id AND p.status='active'
  JOIN lifecycle_items i ON i.id=m.item_id
  JOIN lifecycle_works w ON w.id=i.work_id
  WHERE w.family=${storageFamily} AND i.format IN (SELECT value FROM json_each(${JSON.stringify(formats)}))
    AND v.file_manifest=${sql.raw(fileManifest)}
    AND EXISTS (SELECT 1 FROM lifecycle_version_files f WHERE f.version_id=v.id AND f.item_id=m.item_id)
    AND NOT EXISTS (SELECT 1 FROM ${sql.raw(lostVersionFiles)} lost
      WHERE lost.version_id=v.id AND lost.item_id=m.item_id))`;
}

function video(db: Database, kind: "movie" | "tv", items: RawBuilder<unknown>) {
  return sql`(SELECT p.*,v.id AS version,v.facts_json,${kind === "movie" ? sql`v.movie_id` : sql`v.entry_id,v.target_id`}
    FROM ${items} p JOIN ${sql.table(kind + "_version_keys")} v ON v.version_id=p.version_id
    JOIN ${sql.raw(attributedVideoVersions(db, kind))} h ON h.storage_id=p.version_id
    WHERE NOT EXISTS (SELECT 1 FROM lifecycle_version_files f
      JOIN managed_content_file_keys k ON k.inventory_id=f.file_id
      JOIN media_content_losses l ON l.file_id=k.id
      WHERE f.version_id=p.version_id AND f.item_id=p.item_id))`;
}

const evidence: Record<FamilyIdentity["adapter"], (db: Database, items: RawBuilder<unknown>) => RawBuilder<unknown>> = {
  book: (_, items) => sql`(SELECT p.item_id,p.version_id,p.active,k.book_id,k.kind,k.id FROM ${items} p
    JOIN manifestation_keys k ON k.version_id=p.version_id AND p.work_id='book:' || k.book_id AND p.format=k.kind
    WHERE p.item_id=k.kind || ':' || k.book_id OR p.item_id=k.kind || ':' || k.book_id || ':' || p.policy_key)`,
  movie: (db, items) => sql`(SELECT p.item_id,p.version_id,p.version,p.facts_json,k.id AS target_id,k.movie_id
    FROM ${video(db, "movie", items)} p JOIN movie_target_keys k ON p.item_id=k.scope
      AND p.movie_id=k.movie_id AND p.work_id='movie:' || k.movie_id AND p.policy_key=k.policy_key)`,
  tv: (db, items) => sql`(SELECT p.item_id,p.version_id,p.version,t.target_id,t.entry_id,t.episode_id
    FROM ${video(db, "tv", items)} p JOIN lifecycle_tv_items t ON t.item_id=p.item_id
      AND ${sql.raw(tvEpisodeMember("p","t"))}
    JOIN tv_target_keys k ON k.id=t.target_id AND k.entry_id=t.entry_id AND p.work_id='tv:' || k.entry_id
      AND p.policy_key=k.policy_key AND p.item_id=k.scope || ':' || t.episode_id)`,
  ordered: (_, items) => items,
};

// All viewer projections start here. item_id and version_id remain lifecycle
// keys; additional columns are product facts for the selected version only.
export function verifiedSelection(db: Database, binding: FamilyIdentity<"book">, include: "alternates"): RawBuilder<unknown>;
export function verifiedSelection(db: Database, binding: FamilyIdentity): RawBuilder<unknown>;
export function verifiedSelection(db: Database, binding: FamilyIdentity, include?: "alternates") {
  const items = verifiedItems(binding, include === "alternates");
  return evidence[binding.adapter](db, items);
}
