import type { Database } from "bun:sqlite";
import { lstatSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { z } from "zod";
import { audioEditionLabels } from "@podible/books/performance";
import { PENDING_EDITION_SCORE } from "@podible/books/quality";
import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { playbackRecord, refreshPlayback } from "../../db/lifecycle/playback-record";
import { attemptScope, AttemptStore, LifecycleStore, VersionStore } from "@podible/lifecycle/store";
import { fingerprint } from "@podible/lifecycle/rankings";
import type { File, Version, Publication } from "@podible/engine/values/engine";
import { BookAssets } from "../../library/book-assets";
import { PublicationSources } from "@podible/lifecycle/coordination";
import { remuxAudio } from "../../library/media";
import { adoptBookContent, assertBookObjects } from "../../library/book-storage";
import { getDurationSeconds } from "../../media/probe-cache";
import { fileIdentity, readActive, type LibraryRequest, type Origin } from "./engine-request";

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

// A second request can use the same sealed recording. Validate the exact
// objects again without adopting, probing or remuxing the files a second time.
export async function checkBook(db: Database, root: string, request: LibraryRequest, version: Version,
  files: File[], check: () => void) {
  const from = version.reusedFrom;
  if (from) {
    check();
    const key = typedGet(db,sql<{active:string;item:string;publisher:string}>`
      SELECT version_id active,item_id item,publisher_id publisher FROM lifecycle_publications
      WHERE item_id=${from.item} AND version_id=${from.publication} AND status='active' AND publisher_id IS NOT NULL`);
    if (!key) throw Error("Recording is no longer published");
    const output = bookProof.parse(playbackRecord(db,key).proof.output);
    const destination = bookDestination(root,[{files,output}]);
    await destination.storage();
    check();
    destination.validate();
    return output;
  }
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
  origins: Origin[], publication: Publication, proof: unknown, guard: () => void) {
  const { objects, mime } = bookProof.parse(proof);
  if (objects.length !== files.length) throw Error("Book proof does not cover every file");
  const now = new Date().toISOString();
  const bookId = request.workId, kind = request.stored === "audio" ? "audio" : "ebook";
  const assets = new BookAssets(db, guard);
  const storageItem = kind + ":" + bookId;
  const general = items.includes(storageItem);
  const performance = request.performance;
  const key = "engine:" + version.id;
  // The playback URL belongs to the manifestation. An append preserves
  // its identity and every prior asset, offset and source. The transaction
  // remains invisible until all new objects have been attributed.
  // Sharing an intact recording adds a selection, never a second asset.
  const shared = version.reusedFrom;
  const append = !shared && origins.some(origin => origin.acquisition !== request.acquisition);
  const prefix = append ? request.retained.length : 0;
  if (append && (!prefix || !request.manifestation || kind !== "audio" || version.content.kind !== "parts" || files.length <= prefix ||
      request.retained.some((r, i) => r.file.id !== files[i]?.id || r.file.revision !== files[i]?.revision ||
        r.path !== objects[i]?.path || r.origin.release !== origins[i]?.release ||
        r.origin.transfer !== origins[i]?.transfer || r.origin.acquisition !== origins[i]?.acquisition) ||
      origins.slice(prefix).some(origin => origin.acquisition !== request.acquisition)))
    throw Error("Recording extension changed previously published files");
  const manifestationId = shared ? Number(shared.publication.split(":")[1]) : append ? request.manifestation! :
    assets.ensureManifestation(key, { bookId, kind, preferredScore: PENDING_EDITION_SCORE,
      ...(performance && {
        label: [audioEditionLabels[performance.edition], performance.spec?.narrator, performance.spec?.language]
          .filter(Boolean).join(" · "),
        language: performance.spec?.language,
      }),
    }).id;
  const destination = "book:" + manifestationId;
  const sources = origins.filter((o,i) => i === 0 || origins[i-1]!.transfer !== o.transfer);
  if (new Set(sources.map(o => o.transfer)).size !== sources.length) throw Error("Non-contiguous recording contribution");
  const earlier = sources.filter(o => o.acquisition !== request.acquisition);
  // These aliases already select this exact stream. Recheck every old
  // receipt before changing its length and keep the original publishers.
  const aliases = append ? typedAll(db,sql<{item:string;publisher:string|null;active:number}>`
    SELECT i.item_id AS item,p.publisher_id AS publisher,p.item_id IS NOT NULL AS active FROM lifecycle_version_items i
    LEFT JOIN lifecycle_publications p ON p.item_id=i.item_id AND p.version_id=i.version_id AND p.status='active'
    WHERE i.version_id=${destination} AND i.item_id<>${storageItem}`).map(({item,publisher,active})=>{
      if (!active) return {item};
      const prior=readActive(db,item);
      if (!publisher || !prior || prior==="unverified") throw Error("Unverified shared recording");
      return {item,publisher,prior};
    }) : [];
  const parts = new PublicationSources(db, guard);
  if (shared) {
    if (destination !== shared.publication || !Number.isSafeInteger(manifestationId) || earlier.length !== sources.length ||
        assets.getManifestation(manifestationId)?.book_id !== bookId) throw Error("Changed shared recording");
  } else if (prefix) {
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
      importKey:JSON.stringify(["engine",request.acquisition,version.id,position]),files:group.files },aliases.map(a=>a.item));
    new AttemptStore(db).sourceProgress(group.source.release, "imported", null, now);
  }
  if (assets.isManifestationBlocked(manifestationId)) throw Error("Blocked recording source");
  if (!shared || general) typedRun(db, dbSql.updateTable("manifestation_keys")
    .set({ preferred_score: general ? 0 : -1, updated_at: now }).where("id", "=", manifestationId));
  if (general && duration) typedRun(db, dbSql.updateTable("books").set({ duration_ms: duration }).where("id", "=", bookId));
  const versions = new VersionStore(db);
  for (const item of items) {
    if (shared) {
      versions.share(destination,shared.item,item);
      versions.coverPolicy(destination,shared.item,item,request.acquisition);
    } else if (item !== storageItem) versions.share(destination,storageItem,item);
  }
  // The verified stream may serve both a named performance and the general
  // slot. Fence and promote that entire grant together under the engine lock.
  const scope = attemptScope(request.acquisition);
  versions.ensureScope(scope);
  versions.begin(scope, 0, now, destination, items, request.acquisition);
  if (!versions.promote({ version: destination, wanted: items, verified: items,
    quality: "replacement", fence: { scope, revision: 0 } }))
    throw Error("Changed book publication");
  versions.close(scope, destination);
  for (const {item,publisher,prior} of aliases) {
    if (!publisher || !prior || items.includes(item)) continue;
    versions.coverPolicy(destination,storageItem,item,publisher);
    const next = {...prior, content:version.content, id:fingerprint([item,version.id])};
    const {bindings,result} = publication;
    const id=fingerprint([publication.destination,next.id,bindings]);
    const identities=files.map((f,i)=>fileIdentity(f,objects[i]!.path));
    const evidence=fingerprint([next.id,item,bindings,identities]);
    if (result.kind!=="ready") throw Error("Missing recording proof");
    refreshPlayback(db,{active:destination,item,publisher},prior,next,
      {...publication,id,version:next.id,result:{...result,proof:JSON.stringify({id,evidence,output:proof})}});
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
