import { typedGet, sql } from "@podible/database";
import type { Database } from "bun:sqlite";

// Deletion must consider current, original and seed paths. Never let a
// broken inventory link turn a file in use into an apparently free path.
export function bookPathClaims(db: Database) {

  if (typedGet(db, sql`
    SELECT 1 FROM asset_file_keys k LEFT JOIN lifecycle_files f ON f.id=k.inventory_id WHERE f.id IS NULL
    UNION ALL
    SELECT 1 FROM lifecycle_files f LEFT JOIN asset_file_keys k ON k.inventory_id=f.id
      WHERE f.id GLOB 'asset:*' AND k.id IS NULL LIMIT 1`))
    throw new Error("Retention book file mappings are incomplete");
  return `(SELECT k.id,k.asset_id,f.path,k.identity_path,k.source_path
    FROM asset_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id)`;
}
