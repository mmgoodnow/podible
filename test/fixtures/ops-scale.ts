import { Database } from "bun:sqlite";
import { servicePolicy } from "../../src/service-operations";

export function seedActivityHistory(db: Database) {
  const now = Date.now();
  db.query(`WITH RECURSIVE history(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM history WHERE n+1<40000)
    INSERT INTO operations(id,kind,created_at,max_attempts,stage,input_json,status,due_ms,updated_ms,failures,failure)
    SELECT 'history:'||n,'indexer_feed_sync',?,3,?,?,
      CASE WHEN n%40=0 THEN 'failed' ELSE 'done' END,?,?,CASE WHEN n%40=0 THEN 3 ELSE 0 END,
      CASE WHEN n%40=0 THEN 'provider-unavailable' END FROM history`)
    .run(new Date(now).toISOString(),servicePolicy.indexer_feed_sync.stage,JSON.stringify({ fixture: "x".repeat(512) }),now,now);

  // Match the production history order of magnitude without copying its data.
  const sample = db.query<{ snapshot_json: string }, []>(
    "SELECT snapshot_json FROM transfer_metric_samples WHERE resolution='raw' ORDER BY observed_at DESC LIMIT 1").get();
  if (!sample) throw new Error("Activity scale fixture needs a transfer sample");
  const snapshot = JSON.parse(sample.snapshot_json);
  snapshot.trackers = Array.from({ length: 10 }, (_, i) => ({
    ...snapshot.trackers[i % snapshot.trackers.length], name: `Fixture tracker ${i}`, host: `fixture-${i}.tracker.example`,
  }));
  db.transaction(() => {
    const insert = db.query("INSERT OR REPLACE INTO transfer_metric_samples VALUES('raw',?,?,?)");
    for (let i = 0; i < 1000; i++) {
      const at = new Date(Math.floor(now / 60_000) * 60_000 - i * 60_000).toISOString();
      insert.run(at.slice(0, 16), at, JSON.stringify(snapshot));
    }
  })();
}
