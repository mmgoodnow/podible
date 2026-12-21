import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import { bookRegistrationSql } from "../db/lifecycle/transfer-links";
import { setStewardshipBindingProof, torrentRecords } from "../db/lifecycle/transfers";
import { bookContext } from "./stewardship-attention-query";
import { parseSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import type { StorageRoots } from "./managed-roots";
import { stewardshipObservationSchema, type StewardshipSource } from "./torrent-stewardship-types";
import { stewardshipBindingFromSettings, stewardshipIndexContext, stewardshipIndexKey, type Binding } from "./stewardship-binding";

export function stewardshipStatusIndex(settings: StorageRoots, source: StewardshipSource, row: Record<string, unknown>, binding: Binding, latest: unknown) {
  const parsed = stewardshipObservationSchema.safeParse(latest);
  if (!parsed.success || parsed.data.bindingDigest !== binding.bindingDigest) return null;
  return { key: stewardshipIndexKey(source, binding.clientId, binding.hash), value: {
    version: 1, key: binding.key, bindingDigest: binding.bindingDigest,
    contextJson: stewardshipIndexContext(settings, source, row), latestJson: JSON.stringify(latest),
  } };
}

/** One-time migration only. Batches 100 rows; never called by status/render, never samples a daemon or touches files. */
export function backfillStewardshipStatusIndex(db: Database) {
  const settingsRow = typedGet(db, dbSql.selectFrom("settings").select("value_json").where("id", "=", 1));
  if (!settingsRow) return { scannedCount: 0, indexedCount: 0 };
  let settings: AppSettings;
  try { settings = parseSettings(settingsRow.value_json); }
  catch { return { scannedCount: 0, indexedCount: 0 }; }
  const read = (cursor: number) => typedAll(db, sql<Record<string, unknown> & { id: number; native_id: string; client_id: string; torrent_id: number | null }>`SELECT t.*,b.torrent_id,b.book_id,${sql.raw(bookContext)} AS release_context,
    CASE WHEN json_valid(t.location_json) THEN json_extract(t.location_json,'$.rootId') END AS root_id,
    CASE WHEN json_valid(t.location_json) THEN json_extract(t.location_json,'$.relativePath') END AS relative_path
    FROM ${sql.raw(torrentRecords)} t LEFT JOIN ${sql.raw(bookRegistrationSql())} b ON b.torrent_id=t.id WHERE t.id>${cursor} ORDER BY t.id LIMIT 100`);
  let cursor = 0, scannedCount = 0, indexedCount = 0;
  for (;;) {
    const rows = read(cursor);
    if (!rows.length) break;
    for (const raw of rows) {
      scannedCount++; cursor = raw.id;
      const source = raw.torrent_id === null ? "screen" : "books", row = { ...raw, info_hash: raw.native_id };
      const binding = stewardshipBindingFromSettings(settings, source, row, raw.client_id);
      if (!binding) continue;
      const saved = typedGet(db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", "torrent-stewardship:v1:observation:" + binding.key));
      if (!saved) continue;
      let latest: unknown; try { latest = JSON.parse(saved.value_json).latest; } catch { continue; }
      const entry = stewardshipStatusIndex(settings, source, row, binding, latest);
      if (!entry) continue;
      typedRun(db, dbSql.insertInto("app_state").values({ key: entry.key, value_json: JSON.stringify(entry.value), updated_at: new Date().toISOString() })
        .onConflict(oc => oc.column("key").doUpdateSet(eb => ({ value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at") }))));
      setStewardshipBindingProof(db, raw.client_id, raw.native_id, {
        key: binding.key, bindingDigest: binding.bindingDigest, contextJson: entry.value.contextJson,
      });
      indexedCount++;
    }
  }
  return { scannedCount, indexedCount };
}
