import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { admissionGroups, dispatchAdmission, planAdmission } from "@podible/engine/demand";
import { admitOnce, AttemptStore, DemandStore, LifecycleStore, type Owner } from "@podible/lifecycle/store";
import { maxEpisodes } from "@podible/tv/episodes";
import { ensureJob } from "../job-records";
import type { JobStore, CreateJobInput } from "../job-store";
import { bookFormats, type BookFormat, formatJobs } from "@podible/application/formats";
import { directedSearch, type AutoAcquireOptions } from "@podible/application/book-search";
import { bookReleaseRows } from "./book-attempts";
import { bookScope, reservation } from "./discovery";
import { linkJob, relinquishFailed, reservedJobs, type Lookup } from "./job-links";
import { recordDecisionReleases } from "./releases";
import { videoScope, videoKey } from "./video-attempts";
import { satisfactoryMovie } from "./video-versions";
import { requestReads } from "./request-reads";
import { itemJobKey, type ItemCommand } from "@podible/application/item-command";

type Reason = "initial"|"recovery"|"upgrade";
export type VideoInput = {reason:Reason;decision?:object} & (
  | {kind:"movie";targetId:number;exclude?:number;requestId?:number}
  | {kind:"tv";requestId:number;episodes?:number[];seasons?:boolean}
);
export type AdmissionCommand = {commandId?:string} & (VideoInput |
  {kind:"items";requestId:string;userId:number;reason:"initial"|"upgrade";
    recent?:{workId:string;ids:string[];feed:NonNullable<ItemCommand["feed"]>}} |
  {kind:"book";bookId:number;formats:readonly BookFormat[];options?:AutoAcquireOptions;
    performance?:{policy:string;edition:string;existing:number|null;required:boolean;decision:object};
    publication?:{edition:number;release:number};
    selection?:{id:string;parts:readonly {infoHash?:string|null;url:string}[]};job?:CreateJobInput});
type Episode = {id:string;episode:number;season:number|null;ordinal:number|null;air:string|null};

// Facts only. Unscoped discovery is bound to the requester, not a reservation
// of every episode that may eventually be in a release.
function coverage(db:Database, command:AdmissionCommand) {
  if (command.kind === "items") {
    const {workId,itemIds} = new DemandStore(db).owned(command.requestId,command.userId);
    if (command.recent) {
      const {ids,feed} = command.recent;
      if (command.reason!=="initial" || workId!==command.recent.workId ||
          !typedGet(db, dbSql.selectFrom("lifecycle_works").select("id").where("id", "=", workId).where("family", "=", feed.family)) ||
          ids.some(id=>!itemIds.includes(id))) throw Error("Invalid feed coverage");
      return {workId,ids,target:0};
    }
    return {workId,ids:itemIds,target:0};
  }
  if (command.kind === "book") {
    const formats = command.formats.length ? command.formats : bookFormats;
    return {ids:[...new Set(formats)].map(f=>f+":"+command.bookId),target:command.bookId};
  }
  if (command.kind === "movie") {
    if (!typedGet(db, dbSql.selectFrom("movie_target_keys").select("id").where("id", "=", command.targetId))) throw Error("Unknown movie target");
    if (command.requestId !== undefined && !typedGet(db, sql`SELECT 1 FROM ${sql.raw(requestReads.movie)}
      WHERE id=${command.requestId} AND target_id=${command.targetId} AND withdrawn_at IS NULL`))
      throw Error("Unknown active movie request");
    return {ids:["movie:"+command.targetId],target:command.targetId};
  }
  const request = typedGet(db, sql<{target_id:number}>`SELECT target_id FROM ${sql.raw(requestReads.tv)} WHERE id=${command.requestId} AND withdrawn_at IS NULL`);
  if (!request) throw Error("Unknown active TV request");
  const target = request.target_id;
  const episodes = typedAll(db, sql<Episode>`
    SELECT i.item_id AS id,i.episode_id AS episode,n.season,n.episode AS ordinal,
      e.metadata_json ->> '$.airDate' AS air
    FROM ${sql.raw(requestReads.wanted)} w JOIN lifecycle_tv_items i ON i.target_id=${target} AND i.episode_id=w.episode_id
    JOIN tv_episodes e ON e.id=i.episode_id
    LEFT JOIN tv_episode_numbering n ON n.entry_id=i.entry_id AND n.episode_id=e.id AND n.scheme='tvdb:aired'
    WHERE w.request_id=${command.requestId} ORDER BY n.season IS NULL,n.season,n.episode IS NULL,n.episode,e.id`);
  const requested = command.episodes && [...new Set(command.episodes)];
  if (!command.seasons && requested && (!requested.length || requested.length>maxEpisodes ||
    requested.some(id=>!episodes.some(e=>e.episode===id)))) throw Error("Episode batch is outside this request");
  const ids = command.seasons ? episodes.filter(e=>!requested || requested.includes(e.episode)).map(e=>e.id)
    : requested?.sort((a,b)=>a-b).map(id=>"tv:"+target+":"+id) ?? ["tv:"+target];
  return {target,ids,episodes,unscoped:!command.seasons && !requested};
}

type Book = Extract<AdmissionCommand,{kind:"book"}>;
type Facts = {
  reason:Reason;
  lookup:Lookup;
  groups:Map<string,string>;
  satisfied:Set<string>;
  deferred:string[];
  existing?:Owner;
  missingOwner?:string;
  qualification?:Parameters<LifecycleStore["qualify"]>[1];
  requiredRequest?:string;
  unscoped?:boolean;
  limit?:number;
  task:Book | {kind:"items";workId:string;feed?:ItemCommand["feed"]} |
    {kind:"movie"|"tv";target:number;request?:number;decision?:object;searchGroup?:string};
};

function selectionOwner(db:Database,jobs:JobStore,{selection,bookId,formats}:Book):Owner|undefined {
  if (!selection) return;
  const previous = jobs.latestSelection(bookId,selection.id);
  if (!previous || previous.status==="failed" || previous.status==="cancelled") return;
  if (previous.status==="succeeded") {
    const sources = typedAll(db,dbSql.selectFrom(bookReleaseRows(db)).select(["info_hash","url"])
      .where("book_id","=",bookId).where("media_type","=",formats[0]!)
      .where("status","not in",["failed","cancelled"]));
    if (!selection.parts.every(part=>sources.some(source=>
      part.infoHash ? source.info_hash===part.infoHash.toLowerCase() : source.url===part.url))) return;
  }
  return {id:"discovery:"+previous.id,jobId:previous.id};
}

function facts(db:Database,jobs:JobStore,command:AdmissionCommand,
  {ids,target,episodes,unscoped,workId}:ReturnType<typeof coverage>):Facts {
  const store = new LifecycleStore(db);
  const groups = new Map(ids.map(id=>[id,"group"]));
  const satisfied = new Set<string>(), deferred:string[] = [];
  const common = {groups,satisfied,deferred,qualification:{
    independent:false,exclusive:false,availability:"any" as const,
  }};
  if (command.kind==="items") {
    const {reason} = command;
    if (reason==="initial") for (const id of ids) if (store.item(id).active) satisfied.add(id);
    return {groups,satisfied,deferred,reason,task:{kind:"items",workId:workId!,feed:command.recent?.feed},
      lookup:{reason:reason==="initial" ? undefined : reason}};
  }
  if (command.kind==="book") {
    const {performance} = command;
    if (!command.job) for (const id of ids) groups.set(id,id);
    const scope = command.job && bookScope(JSON.stringify(command.job.payload) ?? null);
    // A continuation needs a new child to validate and persist its item handoff.
    const directed = command.job?.previousJobId !== undefined || scope?.specific || scope?.independent ||
      command.publication || command.selection || directedSearch(command.options ?? {});
    return {...common,reason:"initial",task:command,existing:selectionOwner(db,jobs,command),
      lookup:{directed:!!directed,pinned:performance ? performance.existing ?? -1 : 0},
      missingOwner:performance?.required ? "Missing audiobook request reservation" : undefined};
  }
  const {kind,reason,decision} = command;
  const request = kind==="tv" ? command.requestId : undefined;
  const seasons = kind==="tv" && command.seasons;
  if (seasons) {
    const now = Date.now();
    for (const ep of episodes!) if (groups.has(ep.id)) {
      groups.set(ep.id,String(ep.season));
      if (store.item(ep.id).active) satisfied.add(ep.id);
      else if (!ep.air || !(Date.parse(ep.air)<=now)) deferred.push(ep.id);
    }
  }
  if (kind==="movie" && command.requestId!==undefined && reason==="initial" && satisfactoryMovie(db,target))
    satisfied.add(ids[0]!);
  return {...common,reason,unscoped,limit:seasons ? maxEpisodes : undefined,
    requiredRequest:request!==undefined && (unscoped || reason==="upgrade") ? "tv:"+request : undefined,
    lookup:videoScope(db,kind,target,request,unscoped,kind==="movie" ? command.exclude : undefined),
    task:{kind,target,request,decision,searchGroup:seasons ? crypto.randomUUID() : undefined}};
}

type Binding = {
  input:CreateJobInput;
  id:string;
  key?:number;
  row?:ReturnType<typeof ensureJob>;
  reason:string;
  authority?:"independent"|"request";
  decision?:object;
  movie?:{target:number;key:number};
};

// Allocate the persisted identity and encode the worker payload. Discovery
// identities use the job row number, but no execution exists until linked.
function bind(db:Database,{task,reason}:Facts,items:string[],now:string):Binding {
  if (task.kind==="items") {
    const id = crypto.randomUUID();
    return {id,reason,input:{type:"item_lifecycle",
      payload:{v:1,id,workId:task.workId,action:reason,feed:task.feed},idempotencyKey:itemJobKey(id,task.feed)}};
  }
  if (task.kind==="book") {
    const {bookId,publication,performance,selection} = task;
    const media = items.map(id=>id.split(":")[0]);
    const scheduled = task.job && items.length!==task.formats.length
      ? {...task.job,payload:{...task.job.payload as object,media}} : task.job;
    const input:CreateJobInput = scheduled ?? {type:"acquire",bookId,
      idempotencyKey:publication && "book:publish:"+publication.edition,payload:{
        ...(publication && {oneShot:true,publicationOnly:publication}),
        ...task.options,bookId,media,
        ...(performance && {audioEdition:performance.edition}),
        ...(selection && {oneShot:true,requireResult:true,fixedSelection:selection.id}),
      }};
    if (input.type!=="acquire" || input.bookId!==bookId || input.releaseId!=null) throw Error("Invalid discovery job");
    const row = ensureJob(db,input,input.payload,now);
    const grant = reservation({...row,book_id:bookId});
    if (items.length!==grant.itemIds.length || items.some(item=>!grant.itemIds.includes(item)))
      throw Error("Discovery job changed admission coverage");
    return {...grant,row,input,decision:performance?.decision};
  }
  const {kind,target,request,searchGroup} = task;
  const key = videoKey(db,kind,target,request);
  const batchEpisodeIds = kind==="tv" && items.length ? items.map(item=>Number(item.split(":").at(-1))) : undefined;
  return {id:kind+":"+key,key,reason,movie:kind==="movie" ? {target,key} : undefined,
    decision:batchEpisodeIds || task.decision ? {...task.decision,batchEpisodeIds,searchGroup} : undefined,
    input:{type:formatJobs[kind].acquire,payload:{acquisitionId:key},
      idempotencyKey:(kind==="tv" ? "tv-acquire:" : "movie-acquisition:")+key}};
}

function recordIntent(db:Database,attempts:AttemptStore,{id,decision,movie,reason}:Binding,now:string) {
  if (decision) {
    const json = JSON.stringify(decision);
    attempts.saveDecision(id,json);
    if (movie) recordDecisionReleases(db,"movie",movie.key,json);
  }
  if (movie) typedRun(db, dbSql.insertInto("movie_events").values({
      target_id: movie.target, acquisition_id: movie.key, event_key: "acquisition:" + movie.key + ":queued",
      stage: "requested", created_at: now, message: reason === "upgrade"
        ? "Upgrade check queued; current version remains available" : "Acquisition queued",
    }));
}

export function admit(db:Database, command:AdmissionCommand, jobs:JobStore) {
  const scope = coverage(db,command);
  const anchor = (scope.unscoped ? undefined : scope.ids[0]) ?? scope.episodes?.[0]?.id;
  if (!anchor) throw Error("Missing admission membership");
  // Coverage above verifies the current claim. The inbox receipt belongs to
  // the work and members, not the person whose claim authorized this turn.
  const recent = command.kind==="items" && command.recent;
  const digest = createHash("sha256").update(JSON.stringify(recent || command)).digest("hex");
  return admitOnce(db,recent ? "item-feed:"+digest : command.commandId,digest,anchor,commandId=>{
    const input = facts(db,jobs,command,scope);
    const {reason,satisfied,deferred,existing,requiredRequest,qualification} = input;
    const eligible = scope.ids.filter(id=>!deferred.includes(id));
    const writers = reservedJobs(db,eligible,input.lookup);
    const plan = planAdmission<string,Owner>(existing ? [] : eligible,writers,satisfied);
    if (existing) plan.joined.push(existing);
    if (input.missingOwner && plan.needed.length) throw Error(input.missingOwner);
    const store = new LifecycleStore(db);
    const attempts = new AttemptStore(db);
    const wholeRoster = reason==="upgrade";
    if (!input.unscoped && !(wholeRoster && plan.joined.length)) relinquishFailed(db,writers,plan.needed);
    const result = dispatchAdmission(plan,{
      resume:actions=>jobs.resumeWriters(actions),
      wholeRoster,
      partition:needed=>admissionGroups(needed,input.groups,input.limit ?? Number.MAX_SAFE_INTEGER),
      start(batch):Owner {
        const now = new Date().toISOString();
        const itemIds = input.unscoped ? [] : batch;
        const binding = bind(db,input,itemIds,now);
        const {id,key,authority} = binding;
        if (itemIds.length) store.qualify({reason,itemIds},qualification && {
          ...qualification,independent:authority==="independent",
        });
        else if (!requiredRequest) throw Error("Missing acquisition authorization");
        attempts.start({id,reason:binding.reason,createdAt:now,itemIds,authority,requiredRequest});
        const row = binding.row ?? ensureJob(db,binding.input,binding.input.payload,now);
        if (row.acquisition_id || jobs.getJobExecution(row.id)) throw Error("Conflicting admission job");
        linkJob(db,row.id,id);
        recordIntent(db,attempts,binding,now);
        jobs.enqueueExecution(row.id,binding.input);
        return {id,jobId:row.id,key};
      },
    });
    return {...result,commandId,satisfied:[...satisfied],deferred};
  });
}
