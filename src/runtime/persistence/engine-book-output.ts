import type { Database } from "bun:sqlite";
import { lstatSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { z } from "zod";
import { audioEditionLabels } from "@podible/books/performance";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { dbSql, typedRun } from "@podible/database";
import { AttemptStore, LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { File, Version } from "@podible/engine/values/engine";
import { BookAssets } from "../../library/book-assets";
import { PublicationSources } from "@podible/lifecycle/coordination";
import { remuxAudio } from "../../library/media";
import { adoptBookContent, assertBookObjects } from "../../library/book-storage";
import { getDurationSeconds } from "../../media/probe-cache";
import { fileIdentity, type LibraryRequest, type Origin } from "./engine-request";

const media: Record<string, string> = {
  ".mp3": "audio/mpeg", ".m4b": "audio/mp4", ".epub": "application/epub+zip", ".pdf": "application/pdf",
};
const bookProof = z.object({
  mime: z.string(), objects: z.array(z.object({ path: z.string(), identity: z.string(), durationMs: z.number().int().nonnegative() })),
});

function identity(name: string, bytes: number) {
  const stat = lstatSync(name, { bigint: true });
  if (!stat.isFile() || stat.size !== BigInt(bytes)) throw Error("Book object changed");
  return fingerprint([name, String(stat.dev), String(stat.ino), String(stat.mtimeNs), bytes]);
}

// The streaming asset is the publication. Validate the same ordered objects
// as activation without re-adopting files or creating a derived audio stream.
export function bookDestination(root:string, items:readonly {files:readonly File[]; output:unknown}[]) {
  const records=items.map(({files,output})=>{
    const {objects,mime}=bookProof.parse(output);
    if (objects.length!==files.length || objects.some((object,i)=>
        media[path.extname(files[i]!.pathRef).toLowerCase()]!==mime || (mime.startsWith("audio/") && !object.durationMs)))
      throw Error("Incomplete book destination");
    return objects;
  });
  const paths=records.map(objects=>objects.map(object=>object.path));
  return { paths, digest:fingerprint([root,records]),
    storage:()=>assertBookObjects(root,[...new Set(paths.flat())]),
    validate() {
      for (const [i,objects] of records.entries()) for (const [j,object] of objects.entries())
        if (object.identity!==identity(object.path, items[i]!.files[j]!.bytes)) throw Error("Book destination changed");
    },
  };
}

// Retain an owned copy independent of the download. Playback reads this
// same canonical object through the asset created by the activation change.
export async function checkBook(root: string, request: LibraryRequest, files: File[], check: () => void) {
  const mime = media[path.extname(files[0]!.pathRef).toLowerCase()];
  const audio = request.stored === "audio";
  if (!mime || audio !== mime.startsWith("audio/") || (!audio && files.length !== 1) ||
      files.some(file => media[path.extname(file.pathRef).toLowerCase()] !== mime))
    throw Error("Unsupported book output");
  const objects = [];
  for (const file of files) {
    const prior = request.retained.find(r => r.file.id === file.id && r.file.revision === file.revision);
    const verify = () => { check(); fileIdentity(file, prior?.path); };
    const name = await adoptBookContent(root, prior?.path ?? file.pathRef, fingerprint([file.id, file.revision]), verify);
    verify();
    const durationMs = audio ? Math.round((getDurationSeconds(name, lstatSync(name).mtimeMs) ?? 0) * 1000) : 0;
    if (audio && !(durationMs > 0)) throw Error("Unplayable audio");
    if (!audio) {
      const header = await Bun.file(name).slice(0, 5).text();
      if (!header.startsWith(mime === "application/pdf" ? "%PDF-" : "PK\x03\x04")) throw Error("Invalid ebook header");
    }
    objects.push({ path: name, identity: identity(name, file.bytes), durationMs });
  }
  if (objects.length > 1 && mime === "audio/mp4") {
    const dir = await mkdtemp(path.join(tmpdir(), "podible-audio-"));
    try {
      const output = await remuxAudio(dir, objects.map(o => o.path));
      const seconds = getDurationSeconds(output, lstatSync(output).mtimeMs);
      const duration = objects.reduce((sum, o) => sum + o.durationMs, 0);
      if (!seconds || Math.abs(seconds * 1000 - duration) > 100 * objects.length)
        throw Error("Joined audio duration differs from its members");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  }
  return { mime, objects };
}

export function activateBook(db: Database, request: LibraryRequest, version: Version, items: string[], files: File[],
  origins: Origin[], proof: unknown, guard: () => void) {
  const { objects, mime } = bookProof.parse(proof);
  if (objects.length !== files.length) throw Error("Book proof does not cover every file");
  const now = new Date().toISOString();
  const bookId = request.workId, kind = request.stored === "audio" ? "audio" : "ebook";
  const assets = new BookAssets(db, guard, () => true);
  const storageItem = kind + ":" + bookId;
  const general = items.includes(storageItem);
  const performance = request.performance;
  const key = "engine:" + version.id;
  // The playback URL belongs to the manifestation. An append preserves
  // its identity and every prior asset, offset and source. The transaction
  // remains invisible until all new objects have been attributed.
  // Reusing any earlier source is an append. A complete replacement has
  // its own sources and gets its own playback URL, leaving the old copy intact.
  const append = origins.some(origin => origin.acquisition !== request.acquisition);
  const prefix = append ? request.retained.length : 0;
  if (append && (!prefix || !request.manifestation || kind !== "audio" || version.content.kind !== "parts" || files.length <= prefix ||
      request.retained.some((r, i) => r.file.id !== files[i]?.id || r.file.revision !== files[i]?.revision ||
        r.path !== objects[i]?.path || r.origin.release !== origins[i]?.release ||
        r.origin.transfer !== origins[i]?.transfer || r.origin.acquisition !== origins[i]?.acquisition) ||
      origins.slice(prefix).some(origin => origin.acquisition !== request.acquisition)))
    throw Error("Recording extension changed previously published files");
  const manifestationId = append ? request.manifestation! :
    assets.ensureManifestation(key, { bookId, kind, preferredScore: PENDING_EDITION_SCORE,
      ...(performance && { label: audioEditionLabels[performance.edition], language: performance.spec?.language }),
    }).id;
  const destination = "book:" + manifestationId;
  const sources = origins.filter((o,i) => i === 0 || origins[i-1]!.transfer !== o.transfer);
  if (new Set(sources.map(o => o.transfer)).size !== sources.length) throw Error("Non-contiguous recording contribution");
  const earlier = sources.filter(o => o.acquisition !== request.acquisition);
  const parts = new PublicationSources(db, guard);
  if (prefix) {
    if (!request.publisher) throw Error("Unknown recording publisher");
    parts.appendRecording({version:destination,item:version.item,publisher:request.publisher,writer:request.acquisition,
      prefix:earlier,additions:sources.slice(earlier.length)});
    typedRun(db, dbSql.updateTable("manifestation_keys")
      .set({ preferred_score: PENDING_EDITION_SCORE }).where("id", "=", manifestationId));
  } else {
    parts.sealSources(destination,request.acquisition,sources,version.item,storageItem);
  }
  let duration = 0;
  const groups = sources.map(source => ({ source, size:0, duration:0, files:[] as {
    path:string; sourcePath:string; size:number; start:number; end:number; durationMs:number;
  }[] }));
  for (const [i, o] of objects.entries()) {
    const file = files[i]!;
    if (o.identity !== identity(o.path, file.bytes)) throw Error("Book destination changed");
    duration += o.durationMs;
    const group = groups.find(g => g.source.transfer === origins[i]!.transfer)!;
    if (group.source.release !== origins[i]!.release) throw Error("Wrong recording source");
    group.files.push({ path:o.path,sourcePath:file.pathRef,size:file.bytes,start:group.size,
      end:group.size + file.bytes - 1,durationMs:o.durationMs });
    group.size += file.bytes;
    group.duration += o.durationMs;
  }
  for (const [position, group] of groups.entries()) {
    if (position < earlier.length) continue;
    assets.addAsset({ bookId, kind: group.files.length === 1 ? "single" : "multi", mime,
      totalSize:group.size,durationMs:kind === "audio" ? group.duration : null,
      sourceReleaseId:Number(group.source.release.slice(5)),manifestationId,sequenceInManifestation:position,
      importKey:JSON.stringify(["engine",request.acquisition,version.id,position]),files:group.files });
    new AttemptStore(db).sourceProgress(group.source.release, "imported", null, now);
  }
  if (assets.isManifestationBlocked(manifestationId)) throw Error("Blocked recording source");
  typedRun(db, dbSql.updateTable("manifestation_keys").set({ preferred_score: general ? 0 : -1, updated_at: now })
    .where("id", "=", manifestationId));
  if (general && duration) typedRun(db, dbSql.updateTable("books").set({ duration_ms: duration }).where("id", "=", bookId));
  const versions = new VersionStore(db);
  for (const item of items) {
    if (item !== storageItem) versions.share(destination,storageItem,item);
    versions.publish(item, destination, request.acquisition);
  }
  const byItem = new LifecycleStore(db, undefined, guard).reuseFiles(items);
  for (const item of items) {
    const playable = byItem.get(item);
    if (!playable || playable.length !== files.length || playable.some((f,i) => f.path !== objects[i]!.path))
      throw Error("Missing ordered recording origins");
  }
  if (performance && items.includes(storageItem + ":" + performance.policy))
    new AttemptStore(db).saveDecision(request.acquisition,JSON.stringify({...performance,
    candidate:{ id:manifestationId, count:groups.length, ready:true }}));
}
