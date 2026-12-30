import path from "node:path";
import type { AdmissionCommand } from "../db/lifecycle/admission";
import type { recoveryPerformance } from "../library/audio-editions";
import type { MovieRepo } from "../movies/repo";
import { movieViewEntries } from "../movies/publication";
import { tvRoots, tvViewEntries } from "../tv/publication";
import type { FamilyRegistration } from "./formats";
import type { LibraryViewEntry } from "./library-view";
import { observeFinalizedFile, type RecoveryMount } from "./recovery-filesystem";
import type { RecoveryDatabase } from "./recovery-query";
import type { RecoveryKey, RecoveryResource, RecoveryTarget } from "./recovery-types";
import { observeVideoFile } from "./video-storage";

export type Member = {
  item:string; work:string; family:string; format:string; policy:string; version:string|null;
  pending:number; busy:number; suspended:number; intact:number|null; episode:number|null; air:string|null;
};
type Claim = {item:string; id:string; user:number|null; created:string};
export type LossInventory = {
  adapter: FamilyRegistration["adapter"];
  family: string;
  members: Member[];
  claims: Claim[];
  files: {item:string; version:string; id:string; path:string; sizeBytes:number}[];
};

type VideoRoots = { managedRoot: string; plexViewPath: string };
export type RecoverySettings = { libraryRoot: string; movies: VideoRoots; tv: VideoRoots };
export type RecoveryViews = {
  movies: Pick<MovieRepo,"target" | "movie" | "publicationViewRows">;
  tv: Parameters<typeof tvViewEntries>[0];
};
type Projection = {
  kind: "movie" | "tv";
  namespace: RecoveryKey["namespace"];
  requests: RecoveryResource["requestIds"][number]["namespace"];
  reconcile: "movie_reconcile" | "tv_reconcile";
  ownsSelection(database: RecoveryDatabase): boolean;
  describe(repo: RecoveryViews, id: number, database: RecoveryDatabase): {
    title: string;
    entries(mount: RecoveryMount, settings: RecoverySettings | null): LibraryViewEntry[];
  };
};

// These codecs supply facts and wire identities, never the decision to repair,
// a transaction, or a way to queue work.
type RecoveryPolicy = {
  projection?: Projection;
  address(row:{item:string; target:number|null}):RecoveryTarget;
  mount: "movies" | "tv" | "objects";
  root(settings: RecoverySettings | null, contentRoot: string): string;
  matches(key: RecoveryTarget, member: Member): boolean;
  eligible(member: Member): boolean;
  inventoryId(id: string): string;
  observe: typeof observeFinalizedFile | typeof observeVideoFile;
  encode(key: RecoveryTarget, inventory: LossInventory, needed: Member[],
    performance: (bookId: number, key: string) => ReturnType<typeof recoveryPerformance>): AdmissionCommand[];
};

const objects = {
  address:({item}:{item:string})=>({namespace:"item" as const,id:item}),
  mount: "objects", observe: observeFinalizedFile, inventoryId: (id:string) => id, eligible: () => true,
} as const;
const managed = {
  observe: observeVideoFile, inventoryId: (id:string) => "managed:" + id,
};

export const recoveryPolicies: Record<FamilyRegistration["adapter"], RecoveryPolicy> = {
  book: {
    ...objects,
    root: settings => settings ? path.join(settings.libraryRoot, ".podible", "content") : "",
    matches(_, {work, item, format, policy}) {
      const base = format + ":" + work.slice(5);
      return /^book:[1-9]\d*$/.test(work) && (format === "audio" || format === "ebook") &&
        (item === base || (format === "audio" && item === base + ":" + policy));
    },
    encode(_, {members}, _needed, performance) {
      const {work, format} = members[0]!;
      const bookId = Number(work.slice(5)), base = format + ":" + bookId;
      const specific = members.find(m => m.item !== base);
      if (!Number.isSafeInteger(bookId) || (format !== "audio" && format !== "ebook") ||
          members.some(m => m.format !== format) || !members.some(m => m.item === base) || members.length > 2)
        throw Error("Unknown book policy");
      return [{kind:"book", bookId, formats:[format], reason:"recovery",
        performance:specific && performance(bookId,specific.policy)}];
    },
  },
  movie: {
    address:({item})=>({namespace:"movie-target",id:item.slice("movie:".length)}),
    ...managed, mount: "movies", root: settings => settings?.movies.managedRoot ?? "",
    matches: (key, m) => m.format === "movie" && m.item === "movie:" + key.id,
    eligible: () => true,
    projection: {
      kind:"movie", namespace:"movie-target", requests:"movie-request", reconcile:"movie_reconcile",
      ownsSelection: db => db.versions.some(v => v.id === db.target?.active_version_id &&
        db.acquisitions.some(a => a.id === v.acquisition_id)),
      describe({movies}, id) {
        const target = movies.target(id)!;
        return {title:movies.movie(target.movie_id)!.title,
          entries:(mount, settings) => movieViewEntries(movies, {
            contentRoot:mount.contentRoot, viewRoot:mount.viewRoot, serverViewRoot:settings?.movies.plexViewPath ?? "",
          },{targetId:id,includeStaged:false})};
      },
    },
    encode: key => [{kind:"movie", targetId:Number(key.id), reason:"recovery"}],
  },
  tv: {
    address:({target})=>({namespace:"tv-target",id:String(target)}),
    ...managed, mount: "tv", root: settings => settings?.tv.managedRoot ?? "",
    matches: (key, m) => m.format === "tv" && !!m.episode && m.item === "tv:" + key.id + ":" + m.episode,
    eligible: m => !!m.air && Date.parse(m.air) <= Date.now(),
    projection: {
      kind:"tv", namespace:"tv-target", requests:"tv-request", reconcile:"tv_reconcile",
      ownsSelection: () => true,
      describe({tv}, id, database) {
        return {title:JSON.parse(String(database.entry!.metadata_json)).title,
          entries:(mount, settings) => tvViewEntries(tv,tvRoots(mount.root,settings?.tv.plexViewPath ?? ""),{targetId:id,includeStaged:false})};
      },
    },
    encode(_, {claims}, needed) {
      const batches = new Map<number,number[]>();
      for (const {item,episode} of needed) {
        const claim = claims.find(c => c.item === item && /^tv:[1-9]\d*$/.test(c.id));
        if (!claim || !episode) throw Error("Missing request membership");
        const id = Number(claim.id.slice(3));
        const batch = batches.get(id) ?? [];
        batch.push(episode);
        batches.set(id,batch);
      }
      return [...batches].map(([requestId,episodes]) => ({kind:"tv",requestId,episodes,seasons:true,reason:"recovery"}));
    },
  },
  ordered: {
    ...objects, root: (settings, contentRoot) => contentRoot || (settings ? path.join(settings.libraryRoot, ".podible", "content") : ""),
    matches: (_, m) => m.episode === null,
    encode(_, {family,claims}, needed) {
      const batches = new Map<string, {userId:number; itemIds:string[]}>();
      for (const {item} of needed) {
        const claim = claims.find(c => c.item === item && c.user);
        if (!claim?.user) throw Error("Missing request membership");
        const batch = batches.get(claim.id) ?? {userId:claim.user, itemIds:[]};
        batch.itemIds.push(item);
        batches.set(claim.id,batch);
      }
      return [...batches].map(([requestId,batch]) => ({kind:"items",family,requestId,...batch,reason:"recovery"}));
    },
  },
};
