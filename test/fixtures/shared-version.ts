import type { Database } from "bun:sqlite";
import { DemandStore, VersionStore } from "@podible/lifecycle/store";

// Exercise real demand without relying on a catalog-specific request key.
export function requestSharedItem(db: Database, id: string, at = new Date().toISOString()) {
  const item = db.query<{ format: string; policyKey: string; workId: string; family: string }, [string]>(`
    SELECT i.format,i.policy_key AS policyKey,i.work_id AS workId,w.family FROM lifecycle_items i
    JOIN lifecycle_works w ON w.id=i.work_id WHERE i.id=?`).get(id)!;
  new DemandStore(db).request({ id: "independent", userId: null, source: "library", family: item.family,
    workId: item.workId, items: [{ id, format: item.format, policyKey: item.policyKey }] }, at);
}

// A published consumer with no movie, TV or book projection.
export function publishSharedVersion(db: Database, fileId: string) {
  db.transaction(() => {
    db.run("INSERT INTO lifecycle_works VALUES('album:1','album')");
    db.run("INSERT INTO lifecycle_items VALUES('track:1','album:1','track','default')");
    const versions = new VersionStore(db);
    const file = "managed:" + fileId;
    const origin = db.query<{ acquisition_id: string; transfer_id: string; release_id: string }, [string]>(`
      SELECT acquisition_id,transfer_id,release_id FROM lifecycle_file_sources
      JOIN lifecycle_version_origins USING(version_id,acquisition_id,part) WHERE file_id=?`).get(file)!;
    versions.record({ id: "mix:1", acquisitionId: null, createdAt: new Date().toISOString(),
      items: [{ itemId: "track:1", files: [{ id: file, sequence: 0, sourceId: origin.acquisition_id }] }] });
    db.run("INSERT INTO lifecycle_version_origins VALUES('mix:1',?,?,?,0)",
      [origin.acquisition_id, origin.transfer_id, origin.release_id]);
    versions.publish("track:1", "mix:1");
  })();
}
