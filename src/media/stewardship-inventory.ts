import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { stewardshipSources, bookContext, readStewardshipAttention } from "./stewardship-attention-query";
import type { StewardshipStatus } from "./torrent-stewardship-types";
import { tvPackRetirementNominationPrefix as nominationPrefix } from "../tv/pack-retirement-nominations";

const schema = z.object({ source: z.enum(["all", "books", "screen"]), offset: z.number().int().nonnegative().safe(), limit: z.number().int().min(1).max(50),
  attention: z.object({ clientId: z.string().nullable(), now: z.iso.datetime(), libraryRoot: z.string().nullable(), movieRoot: z.string().nullable(), tvRoot: z.string().nullable() }).strict().optional(),
  packRetirementAtOrAfter: z.string().max(128).optional() }).strict();
export type StewardshipInventoryInput = z.input<typeof schema>;
export type StewardshipInventoryPage = { rows: { source: "books" | "screen"; row: Record<string, unknown>; historyJson?: string; projectionVerified?: boolean }[];
  total: number; summary?: NonNullable<StewardshipStatus["summary"]>; packNominationKeys?: string[] };

/** A single bounded raw page across domain adapters, not a second torrent ownership store. */
export function readStewardshipInventory(db: Database, input: StewardshipInventoryInput): StewardshipInventoryPage {
  const parsed = schema.parse(input), { source, offset, limit } = parsed;
  if (parsed.packRetirementAtOrAfter !== undefined) {
    const keys = typedAll(db, dbSql.selectFrom("app_state").select("key").where("key", ">", nominationPrefix).where("key", "<", nominationPrefix + "~")
      .where("key", ">=", parsed.packRetirementAtOrAfter).where(sql<number>`length(key)`, "<", 128).orderBy("key").limit(limit)).map(row => row.key!);
    return { rows: [], total: keys.length, packNominationKeys: keys };
  }
  if (parsed.attention) return readStewardshipAttention(db, parsed, parsed.attention);
  const sources = stewardshipSources(db);
  const counts = typedGet(db, sql<{ books: number; screen: number }>`SELECT (SELECT COUNT(*) FROM ${sql.raw(sources.books)}) AS books,
    (SELECT COUNT(*) FROM ${sql.raw(sources.screen)}) AS screen`)!;
  const rows: StewardshipInventoryPage["rows"] = [];
  const bookLimit = source !== "screen" && offset < counts.books ? Math.min(limit, counts.books - offset) : 0;
  if (bookLimit) {
    const books = typedAll(db, sql<Record<string, unknown>>`
      SELECT t.native_id AS info_hash,b.book_id,${sql.raw(bookContext)} AS release_context,t.backend,t.client_id,t.root_path,t.root_token,b.torrent_id IS NULL AS reuse,
      CASE WHEN json_valid(t.location_json) THEN json_extract(t.location_json,'$.rootId') END AS root_id,
      CASE WHEN json_valid(t.location_json) THEN json_extract(t.location_json,'$.relativePath') END AS relative_path,b.created_at
      FROM ${sql.raw(sources.books)} ORDER BY t.native_id,t.client_id LIMIT ${bookLimit} OFFSET ${offset}`);
    rows.push(...books.map(row => ({ source: "books" as const, row })));
  }
  const screenLimit = source === "books" ? 0 : limit - rows.length;
  if (screenLimit) {
    const screenOffset = source === "screen" ? offset : Math.max(0, offset - counts.books);
    const screen = typedAll(db, sql<Record<string, unknown>>`SELECT t.* FROM ${sql.raw(sources.screen)} ORDER BY t.id LIMIT ${screenLimit} OFFSET ${screenOffset}`);
    rows.push(...screen.map(row => ({ source: "screen" as const, row })));
  }
  return { rows, total: source === "books" ? counts.books : source === "screen" ? counts.screen : counts.books + counts.screen };
}
