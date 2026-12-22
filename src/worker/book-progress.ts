import type { SyncTransactionCallback } from "../db-transaction";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { JobRow, MediaType, ReleaseRow } from "../app-types";
import { bookRankings, pinned, attached, selection } from "../media/book-ranking";
import type { AcquisitionProgress } from "./acquisition-types";
import {RejectedRelease,type OutcomeKind} from "@podible/engine/acquisition";
import type { SealedSource, Watch } from "../media/download-observation";
import type { ImportRelease, BookSource } from "./imports";
import type { bookTransfer, bookMember, BookTorrentBinding } from "../media/book-torrents";
type ReleaseIdentity = Pick<ReleaseRow,"id"|"book_id"|"info_hash">;
type Receipt = Pick<BookTorrentBinding,"book_id"|"releaseIds"|"client_id"|"root_id"|"root_path"|"root_token"|
  "relative_path"|"registrationId"|"transferId">;
type Attachment = z.infer<typeof attached>;
export type BookProgress = ReturnType<typeof readProgress>;
export function bookCheckpoint(job:JobRow, raw:string|null) {
  const state = selection.parse(raw === null ? {v:1,book:job.book_id} : JSON.parse(raw));
  if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
    throw new Error("Book request changed");
  if (state.completed && (state.attached || state.selection)) throw Error("Book checkpoint changed format");
  return state;
}
type BookPage = Pick<ReturnType<typeof bookRankings.read>,"attempts"|"baseline"|"first"|"context">;
type Pin = z.infer<typeof pinned>;
function validate(media:MediaType,page:BookPage) {
  if (page.attempts.some(({selection})=>selection.parts.some(p=>p.mediaType !== media)))
    throw Error("Wrong format selected");
}
export function restoreBookPlan(rankings: Parameters<typeof bookRankings.read>[0], job:Pick<JobRow,"id">, media:MediaType, saved:Pin) {
  const page = bookRankings.read(rankings,saved.rankingId,"discovery:"+job.id,{offset:saved.approved?.position ?? 0});
  validate(media,page);
  return {...page,...saved};
}

type Request = {id:number;book_id:number;media:MediaType};
export type Acquisition = Request & {
  state:z.infer<typeof selection>;
  phase:AcquisitionProgress["journal"]["phase"];
};
export type ProgressTask = BookSources & {
  transaction<T>(write:SyncTransactionCallback<T>):T;
  observe(pin:Attachment,wanted:()=>void,replace:Parameters<typeof observeBook>[4],state:z.infer<typeof selection>):ReturnType<typeof observeBook>;
  wanted():boolean;
  journal:Pick<AcquisitionProgress["journal"],"selection"|"registration"|"attached"|"validateSubscription">;
};
export function readProgress(ctx: ProgressTask, job:Acquisition, rankings: Parameters<typeof bookRankings.save>[0]) {
  const {journal,active} = ctx;
  const {media,phase,state} = job;
  // Each save replaces the receipt, even when only the submitted prefix changes.
  let snapshot: {receipt:Pin; value:ReturnType<typeof restoreBookPlan>} | undefined;
  let outcome:OutcomeKind|undefined;
  return {
    media,
    demand:{
      get outcome() { return outcome; },
      wanted:ctx.wanted,
      complete:()=>!!state.attached?.parts.every(({part})=>ctx.imported(part)),
      state:()=>z.json().parse(state),
    },
    get attachment() { return state.attached; },
    restore(pin:Attachment) {
      // Recovery can skip observation entirely for a blocked transfer.
      journal.validateSubscription(() => pin.parts.map(saved => {
        const {source} = boundSource(ctx,job,saved);
        const {binding,ref} = ctx.transfer(source);
        if (binding.registrationId !== saved.registration) throw Error("Book transfer changed");
        return {...ref,id:binding.transferId};
      }));
      return pin;
    },
    bind(key:string,position:number,releases:ReleaseIdentity[]) {
      active();
      const parts = releases.map(release => pinSource(ctx,job,release));
      state.attached = attached.parse({key,position,parts});
      journal.attached(state);
      return state.attached;
    },
    clear() {
      delete state.attached;
      journal.selection(state);
    },
    inspecting:phase === "inspection",
    inventory(pin:Attachment,wanted:()=>void) {
      const parts = bookSources(ctx,job,pin,wanted);
      const outstanding = parts.filter((_,i)=>!ctx.imported(pin.parts[i]!.part));
      return outstanding.length ? outstanding : parts;
    },
    observation(pin:Attachment,wanted:()=>void,canReplace:Parameters<typeof observeBook>[4]) {
      if (!isDeepStrictEqual(state.attached,pin)) throw Error("Book choice changed");
      return ctx.observe(pin,wanted,canReplace,state);
    },
    read() {
      const receipt = state.selection;
      if (!receipt) return;
      if (snapshot?.receipt !== receipt) snapshot = {receipt,value:restoreBookPlan(rankings,job,media,receipt)};
      return snapshot.value;
    },
    save(value:BookPage & Partial<Pin>, settled?:Pin["adding"]) {
      active();
      const prior = state.selection;
      if (!isDeepStrictEqual(prior?.adding,settled))
        throw new Error("Unsettled book registration");
      return ctx.transaction(() => {
        validate(media,value);
        const {approved,adding,attempts,baseline,first,context} = value;
        const id = bookRankings.save(rankings,{acquisitionId:"discovery:"+job.id,attempts,baseline,
          first,position:first+(approved?.position ?? 0),context},prior?.rankingId);
        const receipt = pinned.parse({rankingId:id,...(approved && {approved}),...(adding && {adding})});
        (adding ? journal.registration : journal.selection)({...state,selection:receipt});
        state.selection = receipt;
        return id;
      });
    },
    close(result:OutcomeKind) {
      outcome = result;
      active();
      if (state.selection?.adding) throw new Error("Unsettled book registration");
      if (result !== "fulfilled") return;
      delete state.attached;
      delete state.selection;
      state.completed = true;
      journal.selection(state);
    },
  };
}

function inspectionReceipt(release:ReleaseIdentity, row:Receipt|null) {
  if (row && (row.book_id !== release.book_id || !row.releaseIds.includes(release.id)))
    throw new Error("Book inspection binding changed");
  return {v:2 as const,release:release.id,hash:release.info_hash,binding:row && {
    clientId:row.client_id,rootId:row.root_id,rootPath:row.root_path,
    rootToken:row.root_token,relativePath:row.relative_path,
  }};
}

type BookSources<Binding extends Receipt = Receipt> = {
  active():void;
  grant(release:number):(BookSource["payload"] & {part:number;infoHash:string})|null;
  release(id:number):ImportRelease;
  transfer(release:Pick<ReleaseIdentity,"info_hash"|"id">):{binding:Binding;ref:ReturnType<typeof bookTransfer>["ref"]};
  imported(part:number):boolean;
};

function pinSource(ctx: BookSources,job:Request,release:ReleaseIdentity) {
  const grant = ctx.grant(release.id);
  if (!grant || grant.infoHash !== release.info_hash || release.book_id !== job.book_id)
    throw Error("Missing acquisition output");
  const {binding} = ctx.transfer(release);
  return {...inspectionReceipt(release,binding),part:grant.part,registration:binding.registrationId};
}

function boundSource(ctx:BookSources,job:Request,saved:Attachment["parts"][number]) {
  const source = ctx.release(saved.release);
  const grant = ctx.grant(saved.release);
  if (!source || !grant || grant.part !== saved.part || source.info_hash !== saved.hash ||
      grant.infoHash !== saved.hash || source.book_id !== job.book_id) throw Error("Book source changed");
  return {source,grant};
}

function bookSources(ctx: BookSources,job:Request,pin:Attachment,wanted:()=>void) {
  const parts = pin.parts.map(saved => {
    const {source,grant} = boundSource(ctx,job,saved);
    const current = () => {
      ctx.active();
      wanted();
      if (!ctx.imported(saved.part) && !isDeepStrictEqual(saved,pinSource(ctx,job,source)))
        throw Error("Book transfer changed");
    };
    current();
    return {release:source,payload:grant,assertWanted:current} satisfies BookSource;
  });
  return parts;
}

export async function observeBook(ctx: BookSources<BookTorrentBinding> & {
  member(binding:BookTorrentBinding,active:()=>void):ReturnType<typeof bookMember>;
  transaction<T>(write:SyncTransactionCallback<T>):T;
  blocked(hash:string):boolean;
  online?():Promise<boolean>;
},job:Request,pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>,
  subscribe:(members:{id:string;clientId:string;nativeId:string}[]) =>
    import("@podible/engine/observation").ObservationWait, inspect:()=>void) {
  const parts = bookSources(ctx,job,pin,wanted);
  const imported = (part:number) => !!ctx.imported(part);
  const active = () => parts.forEach(part=>part.assertWanted());
  const members = parts.map(({release:source},i) => {
    const {binding,ref} = ctx.transfer(source);
    const part = pin.parts[i]!.part;
    const member = ctx.member(binding,active);
    return {part,output:parts[i]!,source,key:String(source.id),...member,
      storage:imported(part) ? undefined : member.storage,
      transfer:{...ref,id:binding.transferId}};
  });
  function ready(complete:readonly typeof members[number][],receipts:readonly (SealedSource|undefined)[]) {
    return complete.flatMap(({part,output},index) => {
      if (imported(part)) return [];
      const sealed = receipts[index];
      if (!sealed) throw Error("Missing completed book download receipt");
      return [{...output,sealed}];
    });
  }
  return {
    parts:members,wait:subscribe(members.map(m=>m.transfer)),assertActive:active,
    blocked() {
      const part = members.find(m=>ctx.blocked(m.source.info_hash));
      if (part) return new RejectedRelease("blocked",String(part.source.id),part.source.info_hash);
    },
    partial:ready,
    completed(_rows,receipts) {
      const outputs = ready(members,receipts);
      ctx.transaction(() => { active(); inspect(); });
      return outputs.length ? outputs : parts;
    },
    online:ctx.online,canReplace,
  } satisfies Watch<typeof members[number],BookSource>;
}
