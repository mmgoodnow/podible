import type { Database } from "bun:sqlite";
import { lstatSync, realpathSync } from "node:fs";
import { adoptManagedObject, managedObjectRoot, readManagedObject, resolveManagedSource } from "../../media/managed-object";
import path from "node:path";
import type { AppSettings } from "@podible/application/settings-schema";
import { sql, typedAll, typedGet } from "@podible/database";
import type { File, Version, Publication } from "@podible/engine/values/engine";
import { playbackEvidence } from "@podible/lifecycle/publication-facts";
import { fingerprint } from "@podible/lifecycle/rankings";
import { stagedShares } from "@podible/lifecycle/shared-publications";
import { InventoryStore, VersionStore } from "@podible/lifecycle/store";
import { movieLink } from "@podible/movies/plex";
import { tvdbAiredNumber, tvLink } from "@podible/tv/plex";
import { videoFactsSchema, videoMeasurements } from "@podible/video/quality";
import { isVideoExtension, playableVideoMember } from "@podible/video/containers";
import { factsFromVideoProbe, videoProbeSchema, type VideoProbe } from "@podible/video/facts";
import { observedTransfer, playbackRecord } from "../../db/lifecycle/playback-record";
import { publicationLatency } from "./queries";
import { measurePublicationPhase, measureView, recordPublicationLatency, recordPublicationPhase, recordViewLatency } from "../../media/acquisition-latency";
import { assignVideoLink, bindPlayback, videoLink } from "../../db/lifecycle/video-links";
import type { TvEntry, TvEpisode } from "../../tv/types";
import { publishVideoBatch } from "../../db/lifecycle/publications";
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

function privateVersion(db: Database, request: LibraryRequest, item: string, version?: Version) {
  const authorized = version?.reusedFrom ? sql`EXISTS (
    SELECT 1 FROM (${stagedShares(request.acquisition)}) s
    WHERE s.version=${version.id} AND s.storage=${version.reusedFrom.publication}
      AND s.storage=v.id AND s.item=f.item_id)` : sql`v.acquisition_id=${request.acquisition}`;
  const rows = typedAll(db, sql<{ id: number; file: string }>`
    SELECT k.id, f.file_id AS file FROM lifecycle_versions v
    JOIN ${sql.table(request.movie ? "movie_version_keys" : "tv_version_keys")} k ON k.version_id=v.id
    JOIN lifecycle_version_files f ON f.version_id=v.id
    WHERE f.item_id=${item} AND ${authorized}`);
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
  if (privateVersion(db,request,version.item,version)?.id!==id) throw Error("Missing shared handoff");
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

// Freeze the destination before the first Plex write. A retry of a shared
// file must find the same assignment for every member, even after a rename.
export function assignPlexFile(db:Database,id:number,target:number,file:{id:string;relativePath:string},
  media:{entry:Pick<TvEntry,"title"|"year"|"tvdbId">;episodes:TvEpisode[]} |
    {movie:{title:string;year:number|null;tmdbId:number};index:number}) {
  const kind = "entry" in media ? "tv" : "movie";
  const version=kind+":"+id, backing="managed:"+file.id;
  const items="entry" in media ? media.episodes.map(ep=>"tv:"+target+":"+ep.id) : ["movie:"+target];
  const previous=items.map(item=>videoLink(db,version,item,backing));
  if (!items.length || previous.some(row=>row?.relativePath!==previous[0]?.relativePath)) throw Error("Incomplete playback link assignment");
  if (previous[0]) return previous[0];
  const extension=path.extname(file.relativePath);
  const relativePath="entry" in media
    ? tvLink(media.entry,target,id,media.episodes.map(tvdbAiredNumber).sort((a,b)=>a.season-b.season || a.episode-b.episode),extension)
    : movieLink(media.movie,target,id,media.index,extension);
  return items.map(item=>assignVideoLink(db,{version,item,file:backing,relativePath}))[0]!;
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
    const current = db.transaction(() => {
      guard.current();
      const events = request.movie ? new MovieRepo(db, guard.check) : new TvRepo(db, guard.check);
      events.event(request.target, Number(request.acquisition.split(":")[1]), request.acquisition + ":publishing", "publishing", "Verifying in Plex");
      const id = shared ? files.map(member=>{
        if (member.shared?.storage!==shared.storage || member.file.id!==file.id || member.file.revision!==file.revision)
          throw Error("Shared file membership changed");
        return stageShared(db,request,member.shared.version,shared.storage);
      })[0] : prepared.length ? stage(db, request, version, prepared, guard.check) : privateVersion(db, request, version.item)?.id;
      if (!id) throw Error("Missing Plex projection");
      const items=files.filter(m=>m.file.id===file.id && m.file.revision===file.revision).map(m=>m.item);
      const episodes=request.tv?.episodes.filter(ep=>items.includes("tv:"+request.target+":"+ep.id)) ?? [];
      if (request.tv && episodes.length!==items.length) throw Error("TV publication lost episode mapping");
      const assigned=assignPlexFile(db,id,request.target,objectFor(file),request.movie
        ? {movie:request.movie,index:0} : {entry:request.tv!,episodes});
      if (path.join(contentRoot,assigned.content)!==object || assigned.sizeBytes!==file.bytes)
        throw Error("Changed video object");
      return {id,episodes,contentPath:object,relativePath:assigned.relativePath,sizeBytes:assigned.sizeBytes};
    }).immediate();
    if (recovering && !prepared.length) {
      // An interrupted scan may already have exposed this exact file.
      // Check the saved link before issuing another external write.
      const link=path.join(viewRoot,current.relativePath);
      if (lstatSync(link,{throwIfNoEntry:false})) {
        if (realpathSync(link)!==object) throw Error("Pending video destination changed");
        return {...current,submitted:true};
      }
    }
    // Publishing is additive. Only an explicit, fenced retirement can
    // remove another selection or a pending sibling's link.
    await measureView(() => reconcileLibraryView({ contentRoot, viewRoot, entries:[current], retireOnly:new Map(), assertActive: guard.check }),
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
    const assignment=videoLink(db,version,item);
    if (!assignment || path.join(root,assignment.relativePath)!==value.link ||
        version!==item.split(":")[0]+":"+value.id || files.length!==1 ||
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
  entry:{versionId:number;relativePath:string;contentPath:string}, check:()=>void) {
  const staged=privateVersion(db,request,version.item,version);
  const kind=request.movie ? "movies" : "tv";
  const {managedRoot,plexViewPath}=settings[kind];
  const configured=settingsStore(db,check).readSettings()?.[kind];
  const assignment=staged && videoLink(db,request.stored+":"+proof.id,version.item,staged.file);
  if (!staged || assignment?.relativePath!==entry.relativePath || staged.id!==proof.id || staged.file!=="managed:"+objectFor(files[0]!).id ||
      configured?.managedRoot!==managedRoot || configured.plexViewPath!==plexViewPath ||
      entry.contentPath!==proof.object || entry.versionId!==proof.id ||
      path.join(managedRoot,"views","plex",kind,entry.relativePath)!==proof.link ||
      path.posix.join(plexViewPath,entry.relativePath)!==proof.serverPath)
    throw Error("Pending video destination changed");
  checkObject(files[0]!,proof.object,!!version.reusedFrom);
}

export function activateVideo(db: Database, request: LibraryRequest,
  batch: { version: Version; publication:Publication; files: File[]; origins: Origin[]; proof: { id: number; object: string; link: string } }[], guard:()=>void) {
  const family = request.movie ? "movie" : "tv";
  const id = batch[0]?.proof.id;
  if (!id) throw Error("Missing playback proof");
  const groups = new Map<number,string[]>();
  for (const {version,files,proof,publication} of batch) {
    const staged = privateVersion(db, request, version.item, version);
    const assignment=staged && videoLink(db,family+":"+proof.id,version.item,staged.file);
    const root=path.dirname(path.dirname(proof.object));
    if (!staged || !assignment || staged.id !== proof.id || staged.file !== "managed:" + objectFor(files[0]!).id ||
        path.join(root,"views","plex",request.movie ? "movies" : "tv",assignment.relativePath)!==proof.link ||
        !lstatSync(proof.link).isSymbolicLink() || realpathSync(proof.link) !== proof.object) throw Error("Plex projection changed");
    checkObject(files[0]!, proof.object,!!version.reusedFrom);
    bindPlayback(db,assignment,playbackEvidence(db,{active:assignment.version,item:version.item,publisher:request.acquisition},
      version,publication));
    const items = groups.get(proof.id) ?? [];
    items.push(version.item);
    groups.set(proof.id,items);
  }
  const acquisitionId = Number(request.acquisition.split(":")[1]);
  publishVideoBatch(db, family, request.target, groups, acquisitionId);
  // The activation and the one observation per acquisition commit together.
  // All contributors must have finished. Unknown timestamps stay unknown.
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
    const candidates=new Map<string,NonNullable<ReturnType<typeof videoLink>>>();
    const scope=family+":"+request.target+(request.tv ? ":*" : "");
    const inUse=(version:string,file:string)=>typedGet(db,sql`
      SELECT 1 FROM lifecycle_version_files f
      WHERE f.version_id=${version} AND f.file_id=${file} AND f.item_id GLOB ${scope}
        AND (EXISTS (SELECT 1 FROM lifecycle_publications p
          WHERE p.version_id=f.version_id AND p.item_id=f.item_id)
          OR EXISTS (SELECT 1 FROM (${stagedShares()}) s
            WHERE s.storage=f.version_id AND s.item=f.item_id)) LIMIT 1`);
    const nominate=(version:string,item:string,prior?:{link:string;object:string})=>{
      const assigned=videoLink(db,version,item);
      // A discarded private selection might never have reached the publisher.
      if (!prior && !assigned) return;
      if (!assigned || (prior && (path.join(viewRoot,assigned.relativePath)!==prior.link ||
          path.join(contentRoot,assigned.content)!==prior.object))) throw Error("Superseded publication changed");
      if (!inUse(version,assigned.file)) {
        candidates.set(assigned.relativePath,assigned);
        retireOnly.set(assigned.relativePath,path.join(contentRoot,assigned.content));
      }
    };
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
      nominate(prior[0]!.active,item,{object,link});
    }
    for (const version of retired) nominate(version.reusedFrom!.publication,version.item);
    if (!retireOnly.size) return;
    const assertActive=()=>{
      check();
      if (store.readSettings()?.[name].managedRoot!==root) throw Error("Publication mount changed");
      for (const {version,item,file,seal} of candidates.values())
        if (videoLink(db,version,item,file)?.seal!==seal || inUse(version,file)) throw Error("Playback link still in use");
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
