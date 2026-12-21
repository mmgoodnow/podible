import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { DemandStore, type LifecycleStore, type Owner } from "@podible/lifecycle/store";
import { maxEpisodes } from "@podible/tv/episodes";
import { bookFormats, bookJobs, type BookFormat, type FamilyAdapter } from "@podible/application/formats";
import { directedSearch, type AutoAcquireOptions } from "@podible/application/book-search";
import { itemJobKey, type ItemCommand } from "@podible/application/item-command";
import type { JobRow, JobStatus } from "../../app-types";
import type { ensureJob } from "../job-records";
import { bookReleaseRows } from "./book-attempts";
import { bookScope, reservation } from "./discovery";
import type { Lookup } from "./job-links";
import { recordDecisionReleases } from "./releases";
import { videoScope, videoKey } from "./video-attempts";
import { satisfactoryMovie } from "./video-versions";
import { requestReads } from "./request-reads";

type Reason = "initial" | "recovery" | "upgrade";
type JobRecord = Parameters<typeof ensureJob>[1];
export interface AdmissionJob extends JobRecord {
  payload?:Parameters<typeof ensureJob>[2];
  previousJobId?:number;
  reviewAssetIds?:number[];
  status?:JobStatus;
  nextRunAt?:string|null;
}
export type LatestSelection = (bookId:number,id:string)=>Pick<JobRow,"id"|"status">|undefined;
export type VideoInput = {reason:Reason;decision?:object} & (
  | {kind:"movie";targetId:number;exclude?:number;requestId?:number}
  | {kind:"tv";requestId:number;episodes?:number[];seasons?:boolean}
);
type Book = {kind:"book";bookId:number;formats:readonly BookFormat[];reason?:"recovery";options?:AutoAcquireOptions;
  performance?:{policy:string;edition:string;existing:number|null;required:boolean;decision:object};
  publication?:{edition:number;release:number};
  selection?:{id:string;parts:readonly {infoHash?:string|null;url:string}[]};job?:AdmissionJob};
type Ordered = {kind:"items";family:string;requestId:string;userId:number;reason:Reason;itemIds?:string[];
  recent?:{workId:string;ids:string[];feed:NonNullable<ItemCommand["feed"]>}};
export type AdmissionInput = ((Book | VideoInput) & {family?:never}) | Ordered;

type Member = {id:string;format?:string;policyKey?:string;group?:string};
type Grant = {id:string;key?:number;authority?:"independent"|"request";itemIds:readonly string[]};
type Encoding = {
  input:Omit<AdmissionJob,"type">;
  grant:Grant | ((row:{id:number;payload_json:string|null})=>Grant);
  decision?:object;
  project?(now:string,decision:string|undefined):void;
};
type Facts = {
  lookup:Lookup;
  satisfied?:Set<string>;
  deferred?:string[];
  existing?:Owner;
  missingOwner?:string;
};
export type Coverage = {
  workId:string;
  members:Member[];
  reason:Reason;
  receipt?:{prefix:string;identity:object};
  search?:string;
  anchor?:Member;
  requiredRequest?:string;
  limit?:number;
  qualification?:Omit<NonNullable<Parameters<LifecycleStore["qualify"]>[1]>,"independent">;
  facts(item:LifecycleStore["item"]):Facts;
  encode(items:string[]):Encoding;
};
const shared = {exclusive:false,availability:"any"} as const;

function selectionOwner(db:Database,latest:LatestSelection,{selection,bookId,formats}:Book):Owner|undefined {
  if (!selection) return;
  const previous = latest(bookId,selection.id);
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

function book(db:Database,command:Book,latest:LatestSelection):Coverage {
  const {bookId,job,publication,performance,selection,options} = command;
  if (job && (job.type!==bookJobs.acquire || job.bookId!==bookId || job.releaseId!=null)) throw Error("Invalid discovery job");
  const formats = new Set(command.formats.length ? command.formats : bookFormats);
  const scope = bookScope(JSON.stringify(job?.payload ?? options) ?? null);
  const members = [...formats].map(format=>{
    const id = format+":"+bookId;
    return {id,format,policyKey:"default",group:job ? undefined : id};
  });
  return {
    workId:"book:"+bookId,members,qualification:shared,
    reason:command.reason ?? (job?.previousJobId !== undefined ? "recovery" : scope.action),
    facts() {
      // A continuation needs a new child to validate and persist its item handoff.
      const directed = job?.previousJobId !== undefined || scope.specific || scope.independent ||
        publication || selection || directedSearch(options ?? {});
      return {existing:selectionOwner(db,latest,command),
        lookup:{directed:!!directed,pinned:performance ? performance.existing ?? -1 : 0},
        missingOwner:performance?.required ? "Missing audiobook request reservation" : undefined};
    },
    encode(items) {
      const media = members.filter(m=>items.includes(m.id)).map(m=>m.format);
      const scheduled = job && items.length!==command.formats.length
        ? {...job,payload:{...typeof job.payload==="object" && job.payload,media}} : job;
      const input = scheduled ?? {bookId,
        idempotencyKey:publication && "book:publish:"+publication.edition,payload:{
          ...(publication && {oneShot:true,publicationOnly:publication}),
          ...options,bookId,media,
          ...(performance && {audioEdition:performance.edition}),
          ...(selection && {oneShot:true,requireResult:true,fixedSelection:selection.id}),
        }};
      return {input,decision:performance?.decision,grant:row=>reservation({...row,book_id:bookId})};
    },
  };
}

function movie(db:Database,{targetId:target,requestId,reason,exclude,decision}:Extract<VideoInput,{kind:"movie"}>):Coverage {
  const row = typedGet(db, dbSql.selectFrom("movie_target_keys").select(["movie_id","policy_key"]).where("id","=",target));
  if (!row) throw Error("Unknown movie target");
  if (requestId !== undefined && !typedGet(db, sql`SELECT 1 FROM ${sql.raw(requestReads.movie)}
    WHERE id=${requestId} AND target_id=${target} AND withdrawn_at IS NULL`))
    throw Error("Unknown active movie request");
  const id = "movie:"+target;
  return {
    workId:"movie:"+row.movie_id,members:[{id,format:"movie",policyKey:row.policy_key}],reason,qualification:shared,
    facts() {
      return {lookup:videoScope(db,"movie",target,undefined,false,exclude),
        satisfied:requestId!==undefined && reason==="initial" && satisfactoryMovie(db,target) ? new Set([id]) : undefined};
    },
    encode(itemIds) {
      const key = videoKey(db,"movie",target);
      return {decision,grant:{id:"movie:"+key,key,itemIds},
        input:{payload:{acquisitionId:key},idempotencyKey:"movie-acquisition:"+key},
        project(now,json) {
          if (json) recordDecisionReleases(db,"movie",key,json);
          typedRun(db, dbSql.insertInto("movie_events").values({
            target_id:target, acquisition_id:key, event_key:"acquisition:"+key+":queued",
            stage:"requested", created_at:now, message:reason==="upgrade"
              ? "Upgrade check queued; current version remains available" : "Acquisition queued",
          }));
        }};
    },
  };
}

type Episode = {id:string;episode:number;season:number|null;air:string|null};
function tv(db:Database,command:Extract<VideoInput,{kind:"tv"}>):Coverage {
  const {requestId,reason,seasons,decision} = command;
  const request = typedGet(db, sql<{target_id:number;entry_id:number;policy_key:string}>`
    SELECT r.target_id,k.entry_id,k.policy_key FROM ${sql.raw(requestReads.tv)} r
    JOIN tv_target_keys k ON k.id=r.target_id WHERE r.id=${requestId} AND r.withdrawn_at IS NULL`);
  if (!request) throw Error("Unknown active TV request");
  const target = request.target_id;
  const episodes = typedAll(db, sql<Episode>`
    SELECT i.item_id AS id,i.episode_id AS episode,n.season,e.metadata_json ->> '$.airDate' AS air
    FROM ${sql.raw(requestReads.wanted)} w JOIN lifecycle_tv_items i ON i.target_id=${target} AND i.episode_id=w.episode_id
    JOIN tv_episodes e ON e.id=i.episode_id
    LEFT JOIN tv_episode_numbering n ON n.entry_id=i.entry_id AND n.episode_id=e.id AND n.scheme='tvdb:aired'
    WHERE w.request_id=${requestId} ORDER BY n.season IS NULL,n.season,n.episode IS NULL,n.episode,e.id`);
  const requested = command.episodes && new Set(command.episodes);
  const selected = episodes.filter(e=>!requested || requested.has(e.episode));
  if (!seasons && requested && (!requested.size || requested.size>maxEpisodes || selected.length!==requested.size))
    throw Error("Episode batch is outside this request");
  if (!seasons && requested) selected.sort((a,b)=>a.episode-b.episode);
  const unscoped = !seasons && !requested;
  const member = (ep:Episode) => {
    if (ep.id!=="tv:"+target+":"+ep.episode) throw Error("Invalid TV acquisition coverage");
    return {id:ep.id,format:"tv",policyKey:request.policy_key,group:seasons ? String(ep.season) : undefined};
  };
  const searchGroup = seasons ? crypto.randomUUID() : undefined;
  return {
    workId:"tv:"+request.entry_id,members:selected.map(member),reason,qualification:shared,
    // Unscoped discovery is bound to the requester, not a reservation of every episode.
    search:unscoped ? "tv:"+target : undefined,anchor:episodes[0] && member(episodes[0]),
    requiredRequest:unscoped || reason==="upgrade" ? "tv:"+requestId : undefined,
    limit:seasons ? maxEpisodes : undefined,
    facts(item) {
      const satisfied = new Set<string>(), deferred:string[] = [];
      const now = Date.now();
      if (seasons) for (const ep of selected) {
        if (item(ep.id).active) satisfied.add(ep.id);
        else if (!ep.air || !(Date.parse(ep.air)<=now)) deferred.push(ep.id);
      }
      return {satisfied,deferred,lookup:videoScope(db,"tv",target,requestId,unscoped)};
    },
    encode(itemIds) {
      const key = videoKey(db,"tv",target,requestId);
      const batchEpisodeIds = itemIds.length ? itemIds.map(item=>Number(item.split(":").at(-1))) : undefined;
      return {grant:{id:"tv:"+key,key,itemIds},
        decision:batchEpisodeIds || decision ? {...decision,batchEpisodeIds,searchGroup} : undefined,
        input:{payload:{acquisitionId:key},idempotencyKey:"tv-acquire:"+key}};
    },
  };
}

function ordered(db:Database,{requestId,userId,reason,recent,family,itemIds:subset}:Ordered):Coverage {
  const {workId,itemIds} = new DemandStore(db).owned(requestId,userId);
  if (recent && (reason!=="initial" || subset || workId!==recent.workId || recent.feed.family!==family))
    throw Error("Invalid feed coverage");
  const ids = recent?.ids ?? subset ?? itemIds;
  const owned = new Set(itemIds);
  if ((subset && reason==="upgrade") || ids.some(id=>!owned.has(id)))
    throw Error(recent ? "Invalid feed coverage" : "Invalid request coverage");
  return {
    workId,members:ids.map(id=>({id})),reason,
    // The receipt belongs to the work and members, not the person whose claim authorized this turn.
    receipt:recent && {prefix:"item-feed:",identity:recent},
    facts(item) {
      const satisfied = new Set<string>();
      if (reason!=="upgrade") for (const id of ids) if (item(id).active) satisfied.add(id);
      return {satisfied,lookup:{reason:reason==="upgrade" ? reason : undefined}};
    },
    encode(itemIds) {
      const id = crypto.randomUUID(), feed = recent?.feed;
      return {grant:{id,itemIds},input:{
        payload:{v:1,id,workId,action:reason,feed},idempotencyKey:itemJobKey(id,feed)}};
    },
  };
}

// The selected registration determines the decoder. A command cannot change
// the shape of evidence expected by that registration.
type Evidence<C extends AdmissionInput = AdmissionInput> = (db:Database,command:C,latest:LatestSelection)=>Coverage;
function adapter<K extends AdmissionInput["kind"]>(kind:K,read:Evidence<Extract<AdmissionInput,{kind:K}>>):Evidence {
  const matches = (command:AdmissionInput):command is Extract<AdmissionInput,{kind:K}> => command.kind===kind;
  return (db,command,latest) => {
    if (!matches(command)) throw Error("Mismatched admission command");
    return read(db,command,latest);
  };
}

export const admissionEvidence = {
  book:adapter("book",book),
  movie:adapter("movie",movie),
  tv:adapter("tv",tv),
  ordered:adapter("items",ordered),
} satisfies Record<FamilyAdapter,Evidence>;
