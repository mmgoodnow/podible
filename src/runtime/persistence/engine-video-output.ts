import type { Database } from "bun:sqlite";
import { lstatSync, realpathSync } from "node:fs";
import { adoptManagedObject, managedObjectRoot, readManagedObject, resolveManagedSource } from "../../media/managed-object";
import path from "node:path";
import type { AppSettings } from "@podible/application/settings-schema";
import { sql, typedAll, typedGet } from "@podible/database";
import type { File, Version } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { InventoryStore } from "@podible/lifecycle/store";
import { movieLink } from "@podible/movies/plex";
import { tvdbAiredNumber, tvLink } from "@podible/tv/plex";
import { videoFactsSchema, videoMeasurements } from "@podible/video/quality";
import { isVideoExtension, playableVideoMember } from "@podible/video/containers";
import { factsFromVideoProbe, type VideoProbe } from "@podible/video/facts";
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

export type VideoClients = { movie?: MovieLibrary; tv?: TvLibrary; probe?: typeof probeVideo };

// A turn may inspect several episodes mapped to one physical file. Reuse
// probes only while the exact approved inode and revision still match.
export function videoInspection(clients: VideoClients, check: () => void) {
  const cache = new Map<string, VideoProbe>();
  async function probe(file: File) {
    check();
    fileIdentity(file);
    const prior = cache.get(file.revision);
    if (prior) return prior;
    const value = await (clients.probe ?? probeVideo)(file.pathRef);
    check();
    fileIdentity(file);
    cache.set(file.revision, value);
    return value;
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

function checkObject(source: File, object: string) {
  const root = managedObjectRoot(object);
  if (source.pathRef!==object && resolveManagedSource(root,source.pathRef)!==object)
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
    WHERE v.acquisition_id=${request.acquisition} AND f.item_id=${item}`);
  if (rows.length > 1) throw Error("Ambiguous staged video");
  return rows[0];
}

type Member = { item: string; file: File; origin: Origin };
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
export function videoView(db: Database, family: "movie" | "tv", contentRoot: string) {
  const rows = typedAll(db, sql<{ item: string; work: string; id: number; file: string; sizeBytes: number; sequence: number; visible: number }>`
    SELECT f.item_id AS item, i.work_id AS work, k.id, c.path AS file, c.size_bytes AS sizeBytes, f.sequence,
      EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.version_id=v.id AND p.item_id=f.item_id) AS visible
    FROM lifecycle_version_files f JOIN lifecycle_versions v ON v.id=f.version_id
    JOIN ${sql.table(family + "_version_keys")} k ON k.version_id=v.id
    JOIN lifecycle_items i ON i.id=f.item_id JOIN lifecycle_files c ON c.id=f.file_id
    WHERE visible
      OR EXISTS (SELECT 1 FROM lifecycle_acquisitions a
        JOIN lifecycle_engine_events e ON e.acquisition_id=a.id WHERE a.id=v.acquisition_id AND a.status='open')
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
  if (!privateVersion(db, request, version.item)) for (const member of files) {
    const probe = prepared.find(p => p.file.id === member.file.id)?.probe ?? await inspection.probe(member.file);
    if (!probe.streams.some(s => s.codec_type === "video" && !s.disposition?.attached_pic)) throw Error("Missing video stream");
    prepared.push({ ...member, probe });
  }
  const current = await withKeyedMutex({ kind: "publication", key: viewRoot }, async () => {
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
    checkObject(file, object);
    const id = db.transaction(() => {
      guard.current();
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
    await reconcileLibraryView({ contentRoot, viewRoot, entries, assertActive: guard.check });
    return current;
  });
  const serverPath = path.posix.join(profile.plexViewPath, current.relativePath);
  const config = { url: settings.movies.plexUrl, token: settings.movies.plexToken, sectionId: profile.plexSectionId };
  guard.current();
  if (request.movie) {
    const library: MovieLibrary = clients.movie ?? new PlexMovieLibrary(config);
    if (!("submitted" in current)) await library.scan([serverPath]);
    guard.current();
    if (!await library.verify(request.movie, [serverPath])) return null;
  } else {
    const library = clients.tv ?? new PlexTvLibrary(config);
    if (!("submitted" in current)) await library.scan();
    guard.current();
    if (!await library.verify(request.tv!, [{ serverPath, episodes: current.episodes }])) return null;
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
  checkObject(files[0]!,proof.object);
}

export function activateVideo(db: Database, request: LibraryRequest,
  batch: { version: Version; files: File[]; proof: { id: number; object: string; link: string } }[]) {
  const family = request.movie ? "movie" : "tv";
  const id = batch[0]?.proof.id;
  if (!id) throw Error("Missing playback proof");
  const items = batch.map(({ version, files, proof }) => {
    const staged = privateVersion(db, request, version.item);
    if (!staged || staged.id !== id || proof.id !== id || staged.file !== "managed:" + objectFor(files[0]!).id ||
        realpathSync(proof.link) !== proof.object) throw Error("Plex projection changed");
    checkObject(files[0]!, proof.object);
    return version.item;
  });
  const scope = family + ":" + request.target;
  const fence = typedGet(db, sql<{ revision: number }>`SELECT revision FROM lifecycle_publication_scopes WHERE id=${scope}`);
  if (!fence) throw Error("Unknown publication scope");
  stagePublication(db, family, request.target, id, fence.revision, items, Number(request.acquisition.split(":")[1]));
  promoteVideo(db, family, request.target, id, fence.revision, items, items, true);
  clearPublication(db, family, request.target, id);
}
