import path from "node:path";
import { realpathSync } from "node:fs";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { StorageRoots } from "./managed-roots";
import type { StewardshipSource } from "./torrent-stewardship-types";
import { managedRoots, rootIds, type RootId } from "./managed-roots";

export type Binding = { requiresPublication?: true; key: string; media: RootId; label: string; hash: string;
  clientId: string; directory: string; root: string; rootToken: string | null; bindingDigest: string; registered?:{work:string;item:string} };
export const stewardshipPrivateIdSchema = z.string().regex(/^transmission:[a-f0-9-]{36}$/);
const hashSchema = z.string().regex(/^[a-f0-9]{40}$/);

// Preserve historical zero/one-consumer digests. Include every consumer of
// a shared registration so that a change invalidates prior permission.
function consumerContext(row: Record<string, unknown>) {
  if (Array.isArray(row.releaseIds))
    return row.releaseIds.length > 1 ? JSON.stringify(row.releaseIds) : row.releaseIds[0] ?? null;
  return "release_context" in row ? row.release_context : row.release_id;
}
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
function safeRelative(value: unknown): value is string {
  return typeof value === "string" && !path.isAbsolute(value) && !/[\\\x00-\x1f]/.test(value) &&
    value.split("/").every(part => !!part && part !== "." && part !== "..");
}

// A new storage root must explicitly opt into screen bindings. Books require
// separate path and ownership evidence and cannot use a screen location.
const screenLabels = { books: null, movies: "Movie", tv: "TV" } satisfies Record<RootId, string | null>;
const screenRoot = z.enum(rootIds).refine(id => screenLabels[id] !== null && managedRoots[id].layout === "objects");
const screenLocation = z.object({ rootId: screenRoot, relativePath: z.string().refine(safeRelative) }).strict();

// Engine registrations have no legacy ownership columns. Their private
// client, exact transfer ID and release directory are one binding.
export function managedReleaseDirectory(row:Record<string,unknown>,rootId:RootId,privateId:string) {
  if (!stewardshipPrivateIdSchema.safeParse(privateId).success || row.client_id!==privateId ||
      !hashSchema.safeParse(row.native_id).success || row.transfer_id!=="torrent:"+privateId+":"+row.native_id ||
      row.backend!==null || row.root_path!==null || row.root_token!==null || row.ownership_tag!==null ||
      typeof row.offer_key!=="string" || !row.offer_key) return;
  const relativePath="release-"+digest(row.offer_key);
  if (row.location_json===JSON.stringify({rootId,relativePath})) return relativePath;
}

/** Preserve the original collector/evidence identities; the status projection is not ownership authority. */
export function stewardshipBindingFromSettings(settings: StorageRoots | null, source: StewardshipSource, row: Record<string, unknown>, privateId: string): Binding | null {
  if (!settings || !stewardshipPrivateIdSchema.safeParse(privateId).success || row.client_id !== privateId) return null;
  // Engine-owned downloads use a registered release directory for every
  // destination. Older books and independent seeds have separate layouts.
  const engineBook = source==="books" && row.backend===null && row.reuse!==1;
  const hash = source === "books" && !engineBook ? row.info_hash : row.native_id;
  if (!hashSchema.safeParse(hash).success) return null;
  let media: Binding["media"], root: string, directory: string, rootToken: string | null = null, label: string;
  if (engineBook) {
    const target=managedReleaseDirectory(row,"books",privateId);
    if (!path.isAbsolute(settings.libraryRoot) || !target) return null;
    try { root = path.join(realpathSync(settings.libraryRoot),".podible","downloads"); }
    catch { return null; }
    media="books"; directory=path.join(root,target);
    label="Book torrent "+row.id;
  } else if (source === "books" && row.reuse === 1) {
    if (row.root_id !== "books" || !path.isAbsolute(settings.libraryRoot) ||
        typeof row.relative_path !== "string" || !/^reuse\/\.podible-reuse-[0-9a-f]{64}-[0-9a-f-]{36}\/data$/.test(row.relative_path)) return null;
    media = "books";
    root = path.join(settings.libraryRoot, ".podible", "downloads");
    directory = path.join(root, row.relative_path);
    label = "Book cross-seed";
  } else if (source === "books") {
    if (row.backend !== "transmission" || row.root_id !== "books" || row.relative_path !== hash ||
        typeof row.root_path !== "string" || !path.isAbsolute(row.root_path) || !z.string().uuid().safeParse(row.root_token).success) return null;
    media = "books"; root = row.root_path; directory = path.join(root, String(hash)); rootToken = String(row.root_token);
    label = `Book ${Number.isSafeInteger(row.book_id) ? row.book_id : "binding"}`;
  } else {
    let location: unknown;
    try { location = JSON.parse(String(row.location_json)); } catch { return null; }
    const parsed = screenLocation.safeParse(location);
    if (!parsed.success) return null;
    media = parsed.data.rootId;
    const managedRoot = managedRoots[media].storageRoot(settings);
    if (!managedRoot || !path.isAbsolute(managedRoot)) return null;
    root = path.join(managedRoot, "downloads"); directory = path.join(root, parsed.data.relativePath);
    label = `${screenLabels[media]} torrent ${row.id}`;
  }
  const registered=engineBook && typeof row.registeredWork==="string" && typeof row.registeredItem==="string"
    ? {work:row.registeredWork,item:row.registeredItem} : undefined;
  return { ...(registered && {registered}), ...(engineBook && {requiresPublication:true as const}), key: digest([source, privateId, hash]), media, label, hash: String(hash), clientId: privateId, root, directory, rootToken,
    bindingDigest: digest([source, privateId, hash, root, directory, rootToken,
      source !== "books" ? row.id : [row.book_id, consumerContext(row), settings.libraryRoot, ...(engineBook ? [row.id] : []), ...(registered ? [registered] : [])]]) };
}

export const stewardshipIndexPrefix = "torrent-stewardship:v1:binding-index:";
export function stewardshipIndexKey(source: StewardshipSource, clientId: string, hash: string) {
  return stewardshipIndexPrefix + source + ":" + clientId + ":" + hash;
}
export function stewardshipIndexContext(settings: StorageRoots, source: StewardshipSource, row: Record<string, unknown>) {
  if (source === "books" && row.backend===null && row.reuse!==1)
    return JSON.stringify([source, row.client_id, row.native_id, row.book_id, consumerContext(row), row.id,
      row.transfer_id, row.location_json, row.offer_key, settings.libraryRoot]);
  if (source === "books") return JSON.stringify([source, row.client_id, row.info_hash, row.book_id, consumerContext(row),
    row.backend, row.root_path, row.root_token, row.root_id, row.relative_path, settings.libraryRoot]);
  const location = screenLocation.safeParse(JSON.parse(String(row.location_json)));
  return JSON.stringify([source, row.client_id, row.native_id, row.id, row.location_json,
    location.success ? managedRoots[location.data.rootId].storageRoot(settings) : null]);
}
