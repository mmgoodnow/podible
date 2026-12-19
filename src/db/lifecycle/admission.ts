import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { admissionGroups, dispatchAdmission, planAdmission, type Admission, type Resume } from "@podible/engine/demand";
import { admitOnce, AttemptStore, DemandStore, LifecycleStore, type Owner } from "@podible/lifecycle/store";
import { maxEpisodes } from "@podible/tv/episodes";
import { ensureJob } from "../job-records";
import type { JobStore, CreateJobInput } from "../job-store";
import { bookFormats, type BookFormat, formatJobs } from "../../media/formats";
import { directedSearch, type AutoAcquireOptions } from "../../media/book-search";
import { bookReleaseRows } from "./book-attempts";
import { dbSql, typedAll } from "../typed";
import { bookWriters, reservation } from "./discovery";
import { linkJob, relinquishFailed, reservedJobs } from "./job-links";
import { recordVideoDecision, videoAllocation, videoKey } from "./video-attempts";
import { satisfactoryMovie } from "./video-versions";
import { requestReads } from "./request-reads";

type Reason = "initial"|"recovery"|"upgrade";
export type VideoInput = {reason:Reason;decision?:object} & (
  | {kind:"movie";targetId:number;exclude?:number;requestId?:number}
  | {kind:"tv";targetId?:number;requestId?:number;episodes?:number[];seasons?:boolean}
);
export type AdmissionCommand = {commandId?:string} & (VideoInput |
  {kind:"items";requestId:string;userId:number;reason:"initial"|"upgrade"|"reuse"} |
  {kind:"book";bookId:number;formats:readonly BookFormat[];options?:AutoAcquireOptions;
    performance?:{policy:string;edition:string;existing:number|null;required:boolean;decision:object};
    publication?:{edition:number;release:number};
    selection?:{id:string;parts:readonly {infoHash?:string|null;url:string}[]};job?:CreateJobInput});
type Projection = {project:(id:number)=>number;resume?:(actions:readonly Resume[])=>void};
type Episode = {id:string;episode:number;season:number|null;ordinal:number|null;air:string|null};

// Facts only. Unscoped discovery is bound to the requester, not a reservation
// of every episode that may eventually be in a release.
function coverage(db:Database, command:AdmissionCommand) {
  if (command.kind === "items") {
    const {workId,itemIds} = new DemandStore(db).owned(command.requestId,command.userId);
    return {workId,ids:itemIds,target:0};
  }
  if (command.kind === "book") {
    const formats = command.formats.length ? command.formats : bookFormats;
    return {ids:[...new Set(formats)].map(f=>f+":"+command.bookId),target:command.bookId};
  }
  if (command.kind === "movie") {
    if (!db.query("SELECT 1 FROM movie_target_keys WHERE id=?").get(command.targetId)) throw Error("Unknown movie target");
    if (command.requestId !== undefined && !db.query(`SELECT 1 FROM ${requestReads.movie}
      WHERE id=? AND target_id=? AND withdrawn_at IS NULL`).get(command.requestId,command.targetId))
      throw Error("Unknown active movie request");
    return {ids:["movie:"+command.targetId],target:command.targetId};
  }
  const request = command.requestId === undefined ? null : db.query<{target_id:number},[number]>(
    `SELECT target_id FROM ${requestReads.tv} WHERE id=? AND withdrawn_at IS NULL`).get(command.requestId);
  if (command.requestId !== undefined && !request) throw Error("Unknown active TV request");
  const target = command.targetId ?? request?.target_id;
  if (!target || !db.query("SELECT 1 FROM tv_target_keys WHERE id=?").get(target)) throw Error("Unknown TV target");
  if (request && target !== request.target_id) throw Error("Acquisition request does not belong to the active target");
  const episodes = db.query<Episode,[number,number]>(`
    SELECT i.item_id AS id,i.episode_id AS episode,n.season,n.episode AS ordinal,
      e.metadata_json ->> '$.airDate' AS air
    FROM ${requestReads.wanted} w JOIN lifecycle_tv_items i ON i.target_id=? AND i.episode_id=w.episode_id
    JOIN tv_episodes e ON e.id=i.episode_id
    LEFT JOIN tv_episode_numbering n ON n.entry_id=i.entry_id AND n.episode_id=e.id AND n.scheme='tvdb:aired'
    WHERE w.request_id=? ORDER BY n.season IS NULL,n.season,n.episode IS NULL,n.episode,e.id`)
    .all(target,command.requestId ?? -1);
  const requested = command.episodes && [...new Set(command.episodes)];
  if (!command.seasons && requested && (!requested.length || requested.length>maxEpisodes ||
    requested.some(id=>!episodes.some(e=>e.episode===id)))) throw Error("Episode batch is outside this request");
  const ids = command.seasons ? episodes.filter(e=>!requested || requested.includes(e.episode)).map(e=>e.id)
    : requested?.sort((a,b)=>a-b).map(id=>"tv:"+target+":"+id) ?? ["tv:"+target];
  return {target,ids,episodes,unscoped:!command.seasons && !requested};
}

export function admit(db:Database, command:AdmissionCommand, jobs:JobStore | Projection) {
  const {kind} = command;
  const scheduler = "project" in jobs ? null : jobs;
  const {ids,target,episodes,unscoped,workId} = coverage(db,command);
  const anchor = (unscoped ? undefined : ids[0]) ?? episodes?.[0]?.id ??
    db.query<{item_id:string},[number]>("SELECT item_id FROM lifecycle_tv_items WHERE target_id=? LIMIT 1").get(target)?.item_id;
  if (!anchor) throw Error("Missing admission membership");
  const digest = createHash("sha256").update(JSON.stringify(command)).digest("hex");
  return admitOnce(db,command.commandId,digest,anchor,commandId=>{
    if (kind==="book" && command.selection && scheduler) {
      const previous = scheduler.latestSelection(target,command.selection.id);
      if (previous && previous.status!=="failed" && previous.status!=="cancelled") {
        const sources = typedAll(db,dbSql.selectFrom(bookReleaseRows(db)).select(["info_hash","url"])
          .where("book_id","=",target).where("media_type","=",command.formats[0]!)
          .where("status","not in",["failed","cancelled"]));
        if (previous.status!=="succeeded" || command.selection.parts.every(part=>sources.some(source=>
          part.infoHash ? source.info_hash===part.infoHash.toLowerCase() : source.url===part.url))) {
          const primary = {shared:true,acquisition:{id:"discovery:"+previous.id,jobId:previous.id}};
          return {commandId,primary,all:[primary],satisfied:[],deferred:[]};
        }
      }
    }
    const store = new LifecycleStore(db);
    const groups = new Map(ids.map(id=>[id,kind==="book" && !command.job ? id : "group"]));
    const satisfied = new Set<string>(), deferred:string[] = [];
    const reason = kind==="book" ? "initial" : command.reason;
    if (kind==="tv" && command.seasons) {
      const now = Date.now();
      for (const ep of episodes!) if (groups.has(ep.id)) {
        groups.set(ep.id,String(ep.season));
        if (store.item(ep.id).active) satisfied.add(ep.id);
        else if (!ep.air || !(Date.parse(ep.air)<=now)) deferred.push(ep.id);
      }
    }
    if (kind==="movie" && command.requestId!==undefined && reason==="initial" && satisfactoryMovie(db,target))
      satisfied.add(ids[0]!);
    if (kind==="items" && reason==="initial")
      for (const id of ids) if (store.item(id).active) satisfied.add(id);
    const eligible = ids.filter(id=>!deferred.includes(id));
    let writers:Admission<string,Owner>[];
    const candidates = kind==="items" ? reservedJobs(db,ids).filter(row =>
      row.kind===(row.reason==="reuse" ? "torrent_reuse" : "item_lifecycle") &&
      (reason==="initial" ? row.reason!=="reuse" : row.reason===reason)) : [];
    if (kind==="items") {
      writers = candidates.map(row=>({...row,job:{id:row.attempt,jobId:row.job}}));
    } else if (kind==="book") {
      const performance = command.performance;
      writers = command.job || command.publication || command.selection || directedSearch(command.options ?? {}) ? [] :
        bookWriters(db,target,command.formats.length ? command.formats : bookFormats)
          .filter(row=>performance ? row.specific && row.job===performance.existing : !row.specific)
          .map(row=>({...row,job:{id:row.attempt,jobId:row.job},items:row.items.map(f=>f+":"+target)}));
    } else {
      writers = videoAllocation(db,kind,target,kind==="tv" ? command.requestId ?? null : null,eligible,
        !!unscoped,kind==="movie" ? command.exclude : undefined);
    }
    const plan = planAdmission(eligible,writers,satisfied);
    if (kind==="book" && command.performance?.required && plan.needed.length)
      throw Error("Missing audiobook request reservation");
    const searchGroup = kind==="tv" && command.seasons ? crypto.randomUUID() : undefined;
    const result = dispatchAdmission(plan,{
      resume:"project" in jobs ? jobs.resume : actions=>jobs.resumeWriters(actions),
      wholeRoster:reason==="upgrade",
      partition:needed=>admissionGroups(needed,groups,searchGroup ? maxEpisodes : Number.MAX_SAFE_INTEGER),
      start(items):Owner {
        const now = new Date().toISOString();
        const request = kind==="tv" ? command.requestId : undefined;
        const key = kind==="movie" || kind==="tv" ? videoKey(db,kind,target,request) : undefined;
        const uuid = kind==="items" ? crypto.randomUUID() : undefined;
        let input:CreateJobInput;
        if (kind==="book") {
          input = command.job ?? {type:"acquire",bookId:target,
            idempotencyKey:command.publication && "book:publish:"+command.publication.edition,payload:{
            ...(command.publication && {oneShot:true,publicationOnly:command.publication}),
            ...command.options,bookId:target,media:items.map(id=>id.split(":")[0]),
            ...(command.performance && {audioEdition:command.performance.edition}),
            ...(command.selection && {oneShot:true,requireResult:true,fixedSelection:command.selection.id}),
          }};
          if (input.type!=="acquire" || input.bookId!==target || input.releaseId!=null) throw Error("Invalid discovery projection");
        } else if (kind==="items") {
          relinquishFailed(db,candidates,items);
          input = {type:reason==="reuse" ? "torrent_reuse" : "item_lifecycle",
            payload:{v:1,id:uuid,workId,action:reason},idempotencyKey:"item-job:"+uuid};
        } else {
          input = {type:formatJobs[kind].acquire,payload:{acquisitionId:key},
            idempotencyKey:(kind==="tv" ? "tv-acquire:" : "movie-acquisition:")+key};
        }

        // Reserve the numeric projection first. Execution cannot observe the
        // row until the canonical grant, binding and decision have committed.
        const row = scheduler && kind==="book" ? ensureJob(db,input,input.payload,now) : null;
        const discovery = kind==="book" && row ? reservation({...row,book_id:target}) : null;
        const id = discovery?.id ?? uuid ?? kind+":"+key;
        if (row?.acquisition_id || (row && scheduler!.getJobExecution(row.id))) {
          if (row.acquisition_id!==id || !scheduler!.getJobExecution(row.id)) throw Error("Conflicting admission job");
          return {id,jobId:row.id,key};
        }
        if (discovery && (items.length!==discovery.itemIds.length || items.some(item=>!discovery.itemIds.includes(item))))
          throw Error("Discovery projection changed admission coverage");
        if (!unscoped) store.qualify({reason,itemIds:items},kind==="items" ? undefined : {
          independent:discovery?.authority==="independent",exclusive:false,availability:"any",
        });
        const attempts = new AttemptStore(db);
        attempts.start({id,reason:discovery?.reason ?? reason,createdAt:now,itemIds:unscoped ? [] : items,
          authority:discovery?.authority,
          requiredRequest:request===undefined || (!unscoped && reason!=="upgrade") ? undefined : "tv:"+request});
        const jobId = "project" in jobs ? jobs.project(key!) : (row ?? ensureJob(db,input,input.payload,now)).id;
        if (!Number.isSafeInteger(jobId) || jobId<1) throw Error("Invalid acquisition job");
        linkJob(db,jobId,id);
        if (kind==="book" && command.performance) attempts.saveDecision(id,JSON.stringify(command.performance.decision));
        if (kind==="movie" || kind==="tv") {
          const batchEpisodeIds = kind==="tv" && !unscoped ? items.map(item=>Number(item.split(":").at(-1))) : undefined;
          if (batchEpisodeIds || command.decision)
            recordVideoDecision(db,kind,key!,JSON.stringify({...command.decision,batchEpisodeIds,searchGroup}));
        }
        if (kind==="movie" && scheduler) db.run(`INSERT INTO movie_events
          (target_id,acquisition_id,event_key,stage,message,created_at) VALUES(?,?,?,'requested',?,?)`,
          [target,key!,"acquisition:"+key+":queued",reason==="upgrade"
            ? "Upgrade check queued; current version remains available" : "Acquisition queued",now]);
        scheduler?.enqueueExecution(jobId,input);
        return {id,jobId,key};
      },
    });
    return {...result,commandId,satisfied:[...satisfied],deferred};
  });
}
