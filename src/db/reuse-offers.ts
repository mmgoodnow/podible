import type { Database } from "bun:sqlite";
import { inboxResultSchema } from "../media/release-inbox";
import { releaseOfferFromResult } from "../media/release-offer";

// Older commands identify either an inbox row or a saved selection. Index the
// same offer for both without changing the command hash or its job identity.
export function indexReuseOffers(db: Database) {
  db.exec(`CREATE INDEX IF NOT EXISTS reuse_by_offer ON app_state(
    json_extract(value_json,'$.offerKey'),json_extract(value_json,'$.command.scope.media'),
    json_extract(value_json,'$.command.scope.targetId')
  ) WHERE key>='cross-seed:operation:' AND key<'cross-seed:operation:~'`);
  const missing = `op.key>='cross-seed:operation:' AND op.key<'cross-seed:operation:~'
    AND json_extract(op.value_json,'$.offerKey') IS NULL`;
  if (!db.query(`SELECT 1 FROM app_state op WHERE ${missing} LIMIT 1`).get()) return;
  db.transaction(() => {
    const read = db.query<{ key:string; saved:string|null; payload:string|null },[string]>(`
      SELECT op.key,json_extract(copy.value_json,'$.offer.key') saved,i.payload_json payload
      FROM app_state op
      LEFT JOIN app_state copy ON copy.key='cross-seed:selected-copy:'||json_extract(op.value_json,'$.command.selectionCopyId')
      LEFT JOIN release_inbox i ON i.id=json_extract(op.value_json,'$.command.releaseId')
      WHERE ${missing} AND op.key>? ORDER BY op.key LIMIT 250`);
    const save = db.query("UPDATE app_state SET value_json=json_set(value_json,'$.offerKey',?) WHERE key=?");
    let cursor = "";
    for (;;) {
      const rows = read.all(cursor);
      if (!rows.length) break;
      for (const row of rows) {
        const result = row.payload && inboxResultSchema.safeParse(JSON.parse(row.payload));
        const key = row.saved ?? (result && result.success ? releaseOfferFromResult(result.data).key : null);
        if (key) save.run(key, row.key);
      }
      cursor = rows.at(-1)!.key;
    }
  }).immediate();
}
