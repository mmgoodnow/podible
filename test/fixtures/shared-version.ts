import type { Database } from "bun:sqlite";
import { VersionStore } from "@podible/lifecycle/store";

// A published consumer with no movie, TV or book projection.
export function publishSharedVersion(db: Database, fileId: string) {
  db.transaction(() => {
    db.run("INSERT INTO lifecycle_works VALUES('album:1','album')");
    db.run("INSERT INTO lifecycle_items VALUES('track:1','album:1','track','default')");
    const versions = new VersionStore(db);
    const file = "managed:" + fileId;
    const origin = db.query<{ acquisition_id: string; transfer_id: string }, [string]>(`
      SELECT acquisition_id,transfer_id FROM lifecycle_file_sources
      JOIN lifecycle_version_transfers USING(version_id,acquisition_id) WHERE file_id=?`).get(file)!;
    versions.record({ id: "mix:1", acquisitionId: null, createdAt: new Date().toISOString(),
      items: [{ itemId: "track:1", files: [{ id: file, sequence: 0, sourceId: origin.acquisition_id }] }] });
    db.run("INSERT INTO lifecycle_version_transfers VALUES('mix:1',?,?)", [origin.acquisition_id, origin.transfer_id]);
    versions.publish("track:1", "mix:1");
  })();
}
