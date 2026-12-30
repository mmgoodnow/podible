import type { Database } from "bun:sqlite";
import { lstatSync, realpathSync } from "node:fs";
import { adoptManagedObject, managedObjectRoot, readManagedObject, resolveManagedSource } from "../../media/managed-object";
import path from "node:path";
import type { AppSettings } from "@podible/application/settings-schema";
import { sql, typedAll, typedGet } from "@podible/database";
import type { File, Version } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { stagedShares } from "@podible/lifecycle/engine-journal";
import { InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { movieLink } from "@podible/movies/plex";
import { tvdbAiredNumber, tvLink } from "@podible/tv/plex";
import { videoFactsSchema, videoMeasurements } from "@podible/video/quality";
import { isVideoExtension, playableVideoMember } from "@podible/video/containers";
import { factsFromVideoProbe, videoProbeSchema, type VideoProbe } from "@podible/video/facts";
import { observedTransfer, playbackRecord } from "../../db/lifecycle/playback-record";
import { publicationLatency } from "./queries";
import { measurePublicationPhase, measureView, recordPublicationLatency, recordPublicationPhase, recordViewLatency } from "../../media/acquisition-latency";
import { stagePublication, promoteVideo, clearPublication } from "../../db/lifecycle/publications";
import { recordMovieVersion, recordTvVersion } from "../../db/lifecycle/video-versions";
import { claimManagedFile } from "../../media/file-inventory";
import { reconcileLibraryView } from "../../media/library-view";
import { assertVideoStorage, prepareVideoStorage } from "../../media/video-storage";
import { settings as settingsStore } from "./accounts";
import { PlexMovieLibrary } from "../../media/plex-library";
import { probeVideo } from "../../media/probe-video";
import type { MovieLibrary } from "../../movies/publication";
import { MovieRepo } from "../../movies/repo";
import { withKeyedMutex } from "../../runtime/keyed-mutex";
import { PlexTvLibrary } from "../../tv/plex";
import type { TvLibrary } from "../../tv/publication";
import { TvRepo } from "../../tv/repo";
import { fileIdentity, type LibraryRequest, type Origin } from "./engine-request";
import { sealTransfers } from "./engine-sources";
import { packPlayback } from "../../tv/retirement-proof";
import type { TorrentRetirementAdapters } from "../../media/torrent-retirement-types";

export type VideoClients = {
  movie?: MovieLibrary;
  tv?: TvLibrary;
  probe?: typeof probeVideo;
  checkpoint?: { saved?: Record<string, unknown>; save(revision: string, result: VideoProbe): void };
};

// A turn may inspect several episodes mapped to one physical file. Reuse
// probes only while the exact approved inode and revision still match.
export function videoInspection(clients: VideoClients, check: () => void) {
  const cache = new Map<string, Promise<VideoProbe>>();
  async function measure(file: File) {
    const saved = clients.checkpoint?.saved?.[file.revision];
    if (saved !== undefined) return videoProbeSchema.parse(saved);
    const value = videoProbeSchema.parse(await (clients.probe ?? probeVideo)(file.pathRef));
    check();
    fileIdentity(file);
    clients.checkpoint?.save(file.revision, value);
    return value;
  }
  async function probe(file: File) {
    check();
    fileIdentity(file);
    const result = cache.get(file.revision) ?? measure(file);
    cache.set(file.revision, result);
    return result;
  }
  return {
    probe,
    async readProperties(file: File) {
      if (!playableVideoMember(file.pathRef)) return [];
      return videoMeasurements(factsFromVideoProbe(await probe(file), {
        identityVerified: false, cut: null, source: null, proper: null,
      }));
    },
  };
}

function objectFor(file: File) {
  const extension = path.extname(file.pathRef).toLowerCase();
  if (!isVideoExtension(extension)) throw Error("Unsupported video object");
  const id = fingerprint([file.id, file.revision]);
  return { id, relativePath: id + extension, sizeBytes: file.bytes };
}

function checkObject(source: File, object: string, retained=false) {
  const root = managedObjectRoot(object);
  if (!retained && source.pathRef!==object && resolveManagedSource(root,source.pathRef)!==object)
    throw Error("Video object identity changed");
  if (readManagedObject(root,object,{id:objectFor(source).id,sizeBytes:source.bytes})?.presence!=="present")
    throw Error("Missing managed video object");
  fileIdentity(source,object);
}

function privateVersion(db: Database, request: LibraryRequest, item: string) {
  const rows = typedAll(db, sql<{ id: number; file: string }>`
    SELECT k.id, f.file_id AS file FROM lifecycle_versions v
    JOIN ${sql.table(request.movie ? "movie_version_keys" : "tv_version_keys")} k ON k.version_id=v.id
    JOIN lifecycle_version_files f ON f.version_id=v.id
    WHERE f.item_id=${item} AND (v.acquisition_id=${request.acquisition} OR EXISTS(
      SELECT 1 FROM (${stagedShares(request.acquisition)}) s WHERE s.storage=v.id AND s.item=f.item_id))`);
  if (rows.length > 1) throw Error("Ambiguous staged video");
  return rows[0];
}

type Member = { item: string; file: File; origin: Origin; shared?: {version:Version;storage:string} };

// Reuse creates a new, fenced publication with its own destination proof.
// It does not assign the old transfer to another writer or claim a new probe.
function stageShared(db:Database,request:LibraryRequest,version:Version,storage:string) {
  const from=version.reusedFrom;
  const id=Number(storage.split(":")[1]);
  const target=request.stored+":"+request.target;
  if (!from || storage!==request.stored+":"+id || storage!==from.publication ||
      (request.movie ? version.item!==target : !typedGet(db,sql`
        SELECT 1 FROM lifecycle_tv_items a JOIN lifecycle_tv_items b USING(entry_id,episode_id)
        WHERE a.item_id=${from.item} AND b.item_id=${version.item} AND b.target_id=${request.target}
          AND b.entry_id=${request.workId} AND b.item_id=${target} || ':' || b.episode_id`)))
    throw Error("Invalid shared publication");
  const store=new VersionStore(db);
  store.share(storage,from.item,version.item);
  store.coverPolicy(storage,from.item,version.item,request.acquisition);
  if (privateVersion(db,request,version.item)?.id!==id) throw Error("Missing shared handoff");
  return id;
}
function stage(db: Database, request: LibraryRequest, version: Version, files: (Member & { probe: VideoProbe })[], check: () => void) {
  const prior = files.map(({item, file}) => {
    const existing = privateVersion(db, request, item);
    if (existing && existing.file !== "managed:" + objectFor(file).id) throw Error("Video membership changed");
    return existing?.id;
  });
  if (new Set(prior).size !== 1) throw Error("Inconsistent video pack membership");
  if (prior[0]) return prior[0];
  const now = new Date().toISOString();
  // Only the approved version can supply release labels. The stream
  // information still comes exclusively from the matching file probe.
  const term = (key: string) => [...version.edition, ...version.quality].find(t => t[0] === key)?.[1];
  const labels = { identityVerified: true, cut: term("cut") ?? null,
    source: videoFactsSchema.shape.source.parse(term("source") ?? null), proper: term("proper") === "yes" || null };
  const member = files.find(m => m.item === version.item)!;
  const facts = JSON.stringify(factsFromVideoProbe(member.probe, labels));
  const acquisition = Number(request.acquisition.split(":")[1]);
  // One origin per transfer/release pair, one physical row per object.
  // Multiple logical episodes may point to the same physical file.
  const origins: Origin[] = [];
  const objects: (ReturnType<typeof objectFor> & { episodeIds: number[]; part: number })[] = [];
  for (const { file, probe, item, origin } of files) {
    if (origin.acquisition !== request.acquisition) throw Error("Unexpected video source");
    let part = origins.findIndex(o => o.transfer === origin.transfer && o.release === origin.release);
    if (part < 0) part = origins.push(origin) - 1;
    const object = objectFor(file);
    let member = objects.find(m => m.id === object.id);
    if (!member) {
      claimManagedFile(db, { ...object, probe }, now, JSON.stringify);
      member = { ...object, episodeIds: [], part };
      objects.push(member);
    }
    if (member.part !== part) throw Error("Conflicting video source");
    if (request.tv) member.episodeIds.push(Number(item.split(":")[2]));
  }
  const id = request.movie
    ? recordMovieVersion(db, { id: request.target, movie_id: request.workId }, acquisition, facts, now, objects)
    : recordTvVersion(db, { id: request.target, entry_id: request.workId }, acquisition, facts, now, objects);
  const inventory = new InventoryStore(db);
  for (const [part, origin] of origins.entries())
    inventory.source(request.stored + ":" + id, request.acquisition, origin.transfer, origin.release, part);
  if (origins.length > 1)
    sealTransfers(db, request.acquisition, request.stored + ":" + id,
      origins.map(o => ({ releaseId: o.release, transferId: o.transfer })), check);
  return id;
}

// Reconcile the entire managed view. Include private versions from open
// engine publications so verifying episode two cannot unlink episode one.
export function videoView(db: Database, family: "movie" | "tv", contentRoot: string,
  retired?:{items:string[];publication:string}) {
  const rows = typedAll(db, sql<{ item: string; work: string; id: number; file: string; sizeBytes: number; sequence: number; visible: number }>`
    WITH handoffs AS MATERIALIZED (${stagedShares()})
    SELECT f.item_id AS item, i.work_id AS work, k.id, c.path AS file, c.size_bytes AS sizeBytes, f.sequence,
      EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.id AND p.item_id=f.item_id AND p.status='active') AS visible
    FROM lifecycle_version_files f JOIN lifecycle_versions v ON v.id=f.version_id
    JOIN ${sql.table(family + "_version_keys")} k ON k.version_id=v.id
    JOIN lifecycle_items i ON i.id=f.item_id JOIN lifecycle_files c ON c.id=f.file_id
    WHERE ${retired ? sql`v.id=${retired.publication} AND f.item_id IN (SELECT value FROM json_each(${JSON.stringify(retired.items)}))
      AND NOT EXISTS(SELECT 1 FROM handoffs WHERE storage=v.id AND item=f.item_id)
      AND NOT EXISTS(SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.id AND p.item_id=f.item_id)`
      : sql`visible OR EXISTS(SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.id AND p.item_id=f.item_id AND p.status='staged')
      OR EXISTS (SELECT 1 FROM handoffs WHERE storage=v.id AND item=f.item_id)
      OR EXISTS (SELECT 1 FROM lifecycle_acquisitions a
        JOIN lifecycle_engine_events e ON e.acquisition_id=a.id WHERE a.id=v.acquisition_id AND a.status='open')`}
    ORDER BY f.item_id,k.id,f.sequence`);
  const readOnly = () => { throw Error("Read-only video projection"); };
  const movies = new MovieRepo(db, readOnly), tv = new TvRepo(db, readOnly);
  const groups = new Map<string, typeof rows>();
  for (const row of rows) {
    const key = JSON.stringify([row.item.split(":")[1], row.id, row.file]);
    const group = groups.get(key) ?? [];
    group.push(row);
    groups.set(key, group);
  }
  return Array.from(groups.values(), group => {
    const { item, work, id, file, sizeBytes, sequence } = group[0]!;
    const target = Number(item.split(":")[1]), workId = Number(work.split(":")[1]);
    const extension = path.extname(file);
    const entry = family === "tv" ? tv.entry(workId) : null;
    const coordinates = group.map(row => Number(row.item.split(":")[2]));
    const episodes = entry?.episodes.filter(e => coordinates.includes(e.id)) ?? [];
    if (entry && episodes.length !== group.length) throw Error("TV publication lost episode mapping");
    const relativePath = entry
      ? tvLink(entry, target, id, episodes.map(tvdbAiredNumber).sort((a,b) => a.season-b.season || a.episode-b.episode), extension)
      : movieLink(movies.movie(workId)!, target, id, sequence, extension);
    return { id, items: group.map(row => row.item), relativePath, contentPath: path.join(contentRoot, file), sizeBytes, episodes,
      visible: group.some(row => row.visible) };
  });
}

export async function publishVideo(db: Database, request: LibraryRequest, settings: AppSettings, clients: VideoClients,
  inspection: ReturnType<typeof videoInspection>, version: Version, files: Member[],
  guard: { current(): void; check(): void }, recovering=false) {
  const file = files.find(member => member.item === version.item)?.file;
  if (!file || new Set(files.map(f => f.item)).size !== files.length) throw Error("Expected one video file per item");
  const family = request.movie ? "movie" : "tv";
  const profile = request.movie ? settings.movies : settings.tv;
  if (!path.isAbsolute(profile.managedRoot) || !path.isAbsolute(profile.plexViewPath)) throw Error("Invalid Plex root");
  const contentRoot = path.join(profile.managedRoot, "objects");
  const viewRoot = path.join(profile.managedRoot, "views", "plex", request.movie ? "movies" : "tv");
  const object = path.join(contentRoot, objectFor(file).relativePath);
  const prepared: (Member & { probe: VideoProbe })[] = [];
  const shared=files[0]!.shared;
  if (!shared && !privateVersion(db, request, version.item)) for (const member of files) {
    const probe = prepared.find(p => p.file.id === member.file.id)?.probe ?? await inspection.probe(member.file);
    if (!probe.streams.some(s => s.codec_type === "video" && !s.disposition?.attached_pic)) throw Error("Missing video stream");
    prepared.push({ ...member, probe });
  }
  const queued = performance.now();
  const current = await withKeyedMutex({ kind: "publication", key: viewRoot }, async () => {
    recordPublicationPhase(family, "lock_wait", performance.now() - queued);
    guard.current();
    await prepareVideoStorage(settingsStore(db, guard.check), contentRoot);
    guard.current();
    for (const source of new Map(prepared.map(m => [m.file.id, m])).values()) {
      const target = path.join(contentRoot, objectFor(source.file).relativePath);
      if (source.file.pathRef!==target) {
        await adoptManagedObject({ contentRoot, source:source.file.pathRef, ...objectFor(source.file),
          check:()=>{ guard.current(); fileIdentity(source.file); } });
      }
      checkObject(source.file, target);
    }
    checkObject(file, object,!!shared);
    const id = db.transaction(() => {
      guard.current();
      const events = request.movie ? new MovieRepo(db, guard.check) : new TvRepo(db, guard.check);
      events.event(request.target, Number(request.acquisition.split(":")[1]), request.acquisition + ":publishing", "publishing", "Verifying in Plex");
      if (shared) {
        const ids=files.map(member=>{
          if (member.shared?.storage!==shared.storage || member.file.id!==file.id || member.file.revision!==file.revision)
            throw Error("Shared file membership changed");
          return stageShared(db,request,member.shared.version,shared.storage);
        });
        return ids[0];
      }
      return prepared.length ? stage(db, request, version, prepared, guard.check) : privateVersion(db, request, version.item)?.id;
    }).immediate();
    // A staged pack may contain items whose publish intents have not been
    // issued yet. Only preserve their links if an earlier effect made them.
    const entries = videoView(db, family, contentRoot).filter(entry => entry.visible || (entry.id === id && entry.items.includes(version.item)) ||
      lstatSync(path.join(viewRoot, entry.relativePath), { throwIfNoEntry: false })?.isSymbolicLink());
    const current = entries.find(e => e.id === id && e.items.includes(version.item) && e.contentPath === object);
    if (!current) throw Error("Missing Plex projection");
    if (recovering && !prepared.length) {
      // An interrupted scan may already have exposed this exact file.
      // Check the saved link before issuing another external write.
      const link=path.join(viewRoot,current.relativePath);
      if (lstatSync(link,{throwIfNoEntry:false})) {
        if (realpathSync(link)!==object) throw Error("Pending video destination changed");
        return {...current,submitted:true};
      }
    }
    await measureView(() => reconcileLibraryView({ contentRoot, viewRoot, entries, assertActive: guard.check }),
      ms => recordViewLatency(settingsStore(db, guard.check), family, ms));
    return current;
  });
  const serverPath = path.posix.join(profile.plexViewPath, current.relativePath);
  const config = { url: settings.movies.plexUrl, token: settings.movies.plexToken, sectionId: profile.plexSectionId };
  guard.current();
  if (request.movie) {
    const library: MovieLibrary = clients.movie ?? new PlexMovieLibrary(config);
    if (!("submitted" in current)) await measurePublicationPhase(family, "scan_request", () => library.scan([serverPath]));
    guard.current();
    if (!await measurePublicationPhase(family, "verify_catalog", () => library.verify(request.movie!, [serverPath]))) return null;
  } else {
    const library = clients.tv ?? new PlexTvLibrary(config);
    if (!("submitted" in current)) await measurePublicationPhase(family, "scan_request", () => library.scan());
    guard.current();
    if (!await measurePublicationPhase(family, "verify_catalog",
      () => library.verify(request.tv!, [{ serverPath, episodes: current.episodes }]))) return null;
  }
  return { id: current.id, object, link: path.join(viewRoot, current.relativePath), serverPath };
}

// A superseded view can already be gone. Its managed object must still
// match, and a replacement must be playable through the configured view.
export function videoDestination(db:Database,config:AppSettings,media:"movies"|"tv",version:string,
  items:readonly {item:string; selected:boolean; files:readonly File[]; output:unknown}[],
  ports?:Pick<TorrentRetirementAdapters,"movieLibrary"|"packLibrary">) {
  const profile=config[media], root=path.join(profile.managedRoot,"views","plex",media);
  const store=path.join(profile.managedRoot,"objects");
  const outputs=items.map(({item,files,output})=>{
    const value=output as {object:string;link:string;serverPath:string;id:number};
    if (version!==item.split(":")[0]+":"+value.id || files.length!==1 ||
        value.object!==path.join(store,objectFor(files[0]!).relativePath) ||
        !value.link.startsWith(root+path.sep) || path.resolve(value.link)!==value.link ||
        value.serverPath!==path.posix.join(profile.plexViewPath,path.relative(root,value.link)))
      throw Error("Plex destination changed");
    return value;
  });
  const plex={url:config.movies.plexUrl,token:config.movies.plexToken,sectionId:profile.plexSectionId};
  const work=typedGet(db,sql<{id:string}>`SELECT work_id id FROM lifecycle_items WHERE id=${items[0]!.item}`)!.id;
  const readOnly=()=>{ throw Error("Read-only playback verification"); };
  const movie=media==="movies" && new MovieRepo(db,readOnly).movie(Number(work.split(":")[1]));
  const series=media==="tv" && new TvRepo(db,readOnly).entry(Number(work.split(":")[1]));
  const episodes=items.map(({item},i)=>({serverPath:outputs[i]!.serverPath,
    episodes:series ? series.episodes.filter(ep=>ep.id===Number(item.split(":")[2])) : []}));
  return { paths:outputs.map(output=>[output.object]), digest:fingerprint([plex,work,movie,episodes,outputs]),
    storage:()=>assertVideoStorage(settingsStore(db),store),
    validate() {
      for (const [i,{link,object}] of outputs.entries()) if (items[i]!.selected &&
          (!lstatSync(link).isSymbolicLink() || realpathSync(path.dirname(link))!==path.dirname(link) ||
            realpathSync(link)!==object)) throw Error("Video view changed");
    },
    async verify() {
      const verified=movie ? await (ports?.movieLibrary ?? new PlexMovieLibrary(plex)).verify(movie,outputs.map(row=>row.serverPath))
        : series && episodes.every(row=>row.episodes.length===1) && await (ports?.packLibrary ?? packPlayback(plex)).verify(series,episodes);
      if (!verified) throw Error("Plex no longer verifies the selected version");
    },
  };
}

export function assertStagedVideo(db:Database, request:LibraryRequest, settings:AppSettings,
  {version,files,proof}:{version:Version;files:File[];proof:{id:number;object:string;link:string;serverPath:string}},
  entry:ReturnType<typeof videoView>[number], check:()=>void) {
  const staged=privateVersion(db,request,version.item);
  const kind=request.movie ? "movies" : "tv";
  const {managedRoot,plexViewPath}=settings[kind];
  const configured=settingsStore(db,check).readSettings()?.[kind];
  if (!staged || staged.id!==proof.id || staged.file!=="managed:"+objectFor(files[0]!).id ||
      configured?.managedRoot!==managedRoot || configured.plexViewPath!==plexViewPath ||
      entry.contentPath!==proof.object || entry.id!==proof.id ||
      path.join(managedRoot,"views","plex",kind,entry.relativePath)!==proof.link ||
      path.posix.join(plexViewPath,entry.relativePath)!==proof.serverPath)
    throw Error("Pending video destination changed");
  checkObject(files[0]!,proof.object,!!version.reusedFrom);
}

export function activateVideo(db: Database, request: LibraryRequest,
  batch: { version: Version; files: File[]; origins: Origin[]; proof: { id: number; object: string; link: string } }[], guard:()=>void) {
  const family = request.movie ? "movie" : "tv";
  const id = batch[0]?.proof.id;
  if (!id) throw Error("Missing playback proof");
  const groups = new Map<number,string[]>();
  for (const {version,files,proof} of batch) {
    const staged = privateVersion(db, request, version.item);
    if (!staged || staged.id !== proof.id || staged.file !== "managed:" + objectFor(files[0]!).id ||
        realpathSync(proof.link) !== proof.object) throw Error("Plex projection changed");
    checkObject(files[0]!, proof.object,!!version.reusedFrom);
    const items = groups.get(proof.id) ?? [];
    items.push(version.item);
    groups.set(proof.id,items);
  }
  // Verify the entire plan before moving any pointer. A season may combine
  // an existing pack, separate singles and newly acquired episodes.
  const scope = family + ":" + request.target;
  for (const [storage,items] of groups) {
    const fence = typedGet(db, sql<{ revision: number }>`SELECT revision FROM lifecycle_publication_scopes WHERE id=${scope}`);
    if (!fence) throw Error("Unknown publication scope");
    stagePublication(db, family, request.target, storage, fence.revision, items, Number(request.acquisition.split(":")[1]));
    promoteVideo(db, family, request.target, storage, fence.revision, items, items, true);
    clearPublication(db, family, request.target, storage);
  }
  // The activation and the one observation per acquisition commit together.
  // All contributors must have finished. Unknown timestamps stay unknown.
  const acquisitionId = Number(request.acquisition.split(":")[1]);
  const events = request.movie ? new MovieRepo(db, guard) : new TvRepo(db, guard);
  const publicationEvent = (request.movie ? "" : "tv-") + "published:" + request.target + ":" + id;
  events.event(request.target, acquisitionId, publicationEvent, "available", "Verified in Plex");
  const contributors = new Set(batch.flatMap(member => member.origins.filter(o => o.acquisition===request.acquisition).map(o => o.transfer)));
  const times = [...contributors].map(key => observedTransfer(db, request.acquisition, key)?.completedAt);
  const completed = times.map(t=>Date.parse(t ?? ""));
  recordPublicationLatency(publicationLatency(db,guard), {
    media: family, acquisitionId, queuedAt: events.acquisition(acquisitionId)!.created_at,
    completeAt: completed.length && completed.every(Number.isFinite) ? new Date(Math.max(...completed)).toISOString() : null,
    publishingEvent: request.acquisition + ":publishing", publicationEvent,
  });
}

// Retire only a displaced publication's own links. The previous receipt is
// still sealed against its item and backing bytes, even after supersession.
export async function reconcilePublicationChanges(db:Database,request:LibraryRequest,settings:AppSettings,check:()=>void,
  changes:readonly {item:string;version:string;previous:string|null}[],retired:readonly Version[]) {
  const family=request.movie ? "movie" : "tv";
  const name=request.movie ? "movies" : "tv";
  const root=settings[name].managedRoot;
  const contentRoot=path.join(root,"objects"), viewRoot=path.join(root,"views","plex",name);
  await withKeyedMutex({kind:"publication",key:viewRoot},async()=>{
    check();
    const store=settingsStore(db,check);
    await assertVideoStorage(store,contentRoot);
    const retireOnly=new Map<string,string>();
    const replacements:{item:string;active:string;link:string;object:string}[]=[];
    for (const {item,version,previous} of changes) {
      const prior=typedAll(db,sql<{active:string;publisher:string;item:string}>`
        SELECT version_id active,publisher_id publisher,item_id item FROM lifecycle_playback_records
        WHERE item_id=${item} AND version->>'$.id'=${previous}`);
      if (prior.length!==1) throw Error("Ambiguous superseded publication");
      const {object,link}=playbackRecord(db,prior[0]!).proof.output;
      const current=typedGet(db,sql<{active:string;publisher:string;item:string}>`
        SELECT version_id active,publisher_id publisher,item_id item FROM lifecycle_publications p
        JOIN lifecycle_playback_records r USING(version_id,item_id,publisher_id)
        WHERE p.status='active' AND p.item_id=${item} AND p.publisher_id=${request.acquisition}
          AND r.version->>'$.id'=${version}`);
      if (!current || !link.startsWith(viewRoot+path.sep)) throw Error("Replacement publication changed");
      const output=playbackRecord(db,current).proof.output;
      replacements.push({item,active:current.active,link:output.link,object:output.object});
      // A single file can still serve another active or staged episode.
      if (!typedGet(db,sql`SELECT 1 FROM lifecycle_publications p
        JOIN lifecycle_version_files f USING(version_id,item_id)
        WHERE p.version_id=${prior[0]!.active} AND p.item_id GLOB ${family+":"+request.target+(request.tv ? ":*" : "")}
          AND f.file_id IN (SELECT file_id FROM lifecycle_version_files
            WHERE version_id=p.version_id AND item_id=${item}) LIMIT 1`))
        retireOnly.set(path.relative(viewRoot,link),object);
    }
    // Reconstruct the exact link even when several retired episodes shared
    // one private file. Another policy's links have a different destination.
    const discarded=new Map<string,string[]>();
    for (const version of retired) {
      const id=version.reusedFrom!.publication;
      const items=discarded.get(id) ?? [];
      items.push(version.item);
      discarded.set(id,items);
    }
    for (const [publication,items] of discarded)
      for (const entry of videoView(db,family,contentRoot,{items,publication}))
        retireOnly.set(entry.relativePath,entry.contentPath);
    if (!retireOnly.size) return;
    const assertActive=()=>{
      check();
      if (store.readSettings()?.[name].managedRoot!==root) throw Error("Publication mount changed");
      for (const {active,item,link,object} of replacements) {
        if (!typedGet(db,sql`SELECT 1 FROM lifecycle_publications WHERE status='active' AND version_id=${active}
          AND item_id=${item} AND publisher_id=${request.acquisition}`) || realpathSync(link)!==object)
          throw Error("Replacement publication changed");
      }
    };
    await measureView(() => reconcileLibraryView({contentRoot,viewRoot,entries:[],retireOnly,assertActive}),
      ms => recordViewLatency(store, family, ms));
  });
}
