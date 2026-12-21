import { fileManifest, lostVersionFiles } from "@podible/lifecycle/store";

// Presentation only. Writers must still see a damaged incumbent and its fence.
export const verifiedItems = `(SELECT p.item_id,p.version_id
  FROM lifecycle_publications p
  JOIN lifecycle_versions v ON v.id=p.version_id
  JOIN lifecycle_version_items m ON m.version_id=v.id AND m.item_id=p.item_id
  JOIN lifecycle_items i ON i.id=m.item_id
  WHERE p.status='active' AND v.file_manifest=${fileManifest}
    AND EXISTS (SELECT 1 FROM lifecycle_version_files f WHERE f.version_id=v.id AND f.item_id=m.item_id)
    AND NOT EXISTS (SELECT 1 FROM ${lostVersionFiles} lost
      WHERE lost.version_id=v.id AND lost.item_id=m.item_id))`;
