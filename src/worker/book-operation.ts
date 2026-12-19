import { bookFamily } from "@podible/books/family";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { bookInputs } from "./acquire";
import { restoreBookRanking, saveBookRanking } from "./book-selection";
import { offer, pinned, attached, selection } from "../media/book-ranking";
import { requestedForJob } from "./book-demand";
import type { Scope } from "./acquisition-operation";
import { acquisitionSubject, resume, RejectedRelease } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { SealedSource, Watch } from "../media/download-observation";
import { bookRecovery } from "./book-recovery";
import { bookImportStages, type BookSource } from "./imports";
import { assertWorkerActive, type WorkerContext } from "./context";
import { bookTransfer, bookMember, type BookTorrentBinding } from "../media/book-torrents";
import { pendingBookRegistration } from "./book-registration";

type Attachment = z.infer<typeof attached>;

export interface BookProgress {
  readonly attachment?:Attachment;
  restore(pin:Attachment):Attachment;
  readonly inspecting:boolean;
  inventory(pin:Attachment,wanted:()=>void):ReturnType<typeof bookSources>;
  bind(key:string,position:number,releases:ReleaseRow[]):Attachment;
  observation(pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>):ReturnType<typeof bookObservation>;
  clear():void;
  readonly media: MediaType;
  withdrawn(skipped: boolean): void;
  read(): (z.infer<typeof offer> & {rankingId:string}) | undefined;
  save(value: unknown, settled?: z.infer<typeof offer>["adding"]): string;
  finish(): void;
}

function checkpoint(job:JobRow, raw:string|null) {
  const state = selection.parse(raw === null ? {v:1,book:job.book_id} : JSON.parse(raw));
  if (state.book !== job.book_id || state.book !== JSON.parse(job.payload_json!).bookId)
    throw new Error("Book request changed");
  if (state.completed && (state.attached || state.selection)) throw Error("Book checkpoint changed format");
  return state;
}

function checked(media:MediaType, value:unknown) {
  const selected = offer.parse(value);
  if (selected.decision.selections.some(group =>
    group.parts.some(p => p.mediaType !== media))) throw new Error("Wrong format selected");
  return selected;
}

function restore(repo:WorkerContext["repo"], job:JobRow, media:MediaType, saved:z.infer<typeof pinned>) {
  const review = restoreBookRanking(repo,job.id,saved.rankingId,saved.approved?.position ?? 0);
  return {...checked(media,{...saved,...review}),rankingId:saved.rankingId};
}

export function bookSettlement({ctx,claim,job}:Scope) {
  const state = checkpoint(job,claim.state_json);
  const media = ctx.repo.assertBookReservation(job,true);
  const saved = state.selection;
  if (!media || !saved?.adding) throw new Error("Missing pending registration");
  const plan = restore(ctx.repo,job,media,saved);
  const repair = JSON.parse(job.payload_json!).repairReviewJobId;
  return pendingBookRegistration(ctx,job.id,state.book,media,plan,
    repair ? "recovery" : saved.approved?.assessment ? "upgrade" : "initial");
}

export async function bookFacts({ctx,journal,job,active,waits:waitsFor}:Scope) {
  const {repo} = ctx;
  const {cursor,phase} = journal;
  const state = checkpoint(job,cursor.state_json);
  if ((phase === "transfer" || phase === "inspection") && !state.attached) throw Error("Missing acquisition outputs");
  const media = repo.assertBookReservation(job);
  if ((phase === "registration") !== !!state.selection?.adding)
    throw Error("Book registration checkpoint changed");
  if (!media && !state.completed) throw Error("Missing book reservation");
  if (!media || state.completed) return null;
  let skipped = false, cancelled = false;
  const progress: BookProgress = {
    media,
    get attachment() { return state.attached; },
    restore(pin) {
      // Recovery can skip observation entirely for a blocked transfer.
      journal.validateSubscription(() => pin.parts.map(saved => {
        const {source} = boundSource(ctx,job,saved);
        const {binding,ref} = bookTransfer(repo,source);
        if (binding.registrationId !== saved.registration) throw Error("Book transfer changed");
        return {...ref,id:binding.transferId};
      }));
      return pin;
    },
    bind(key,position,releases) {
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
    inventory(pin,wanted) {
      const parts = bookSources(ctx,job,pin,wanted);
      const outstanding = parts.filter((_,i)=>!repo.assets.findAssetByProducer(job.id,pin.parts[i]!.part));
      return outstanding.length ? outstanding : parts;
    },
    observation(pin,wanted,canReplace) {
      if (!isDeepStrictEqual(state.attached,pin)) throw Error("Book choice changed");
      return bookObservation(ctx,job,pin,wanted,canReplace,
        transfers => waitsFor.group(transfers,z.json().parse(state)),
        () => journal.inspected(state));
    },
    withdrawn(missingDemand) { skipped = missingDemand; cancelled = true; },
    read() {
      const saved = state.selection;
      return saved ? restore(repo,job,media,saved) : undefined;
    },
    save(value, settled) {
      active();
      const prior = state.selection;
      if (!isDeepStrictEqual(prior?.adding,settled))
        throw new Error("Unsettled book registration");
      return repo.transaction(() => {
        const selected = checked(media,value);
        const {approved, adding} = selected;
        const id = saveBookRanking(repo,job.id,selected,prior?.rankingId);
        const receipt = pinned.parse({rankingId:id,...(approved && {approved}),...(adding && {adding})});
        (adding ? journal.registration : journal.selection)({...state,selection:receipt});
        state.selection = receipt;
        return id;
      });
    },
    finish() {
      active();
      if (state.selection?.adding) throw new Error("Unsettled book registration");
      delete state.attached;
      delete state.selection;
      state.completed = true;
      journal.selection(state);
    },
  };
  const facts = await bookInputs(ctx,job,progress);
  if (!facts || "publisher" in facts) return facts;
  return {...facts,demand() {
      if (state.selection?.adding) throw new Error("Unsettled book registration");
      // Recheck under the terminal write lock: demand can return after inspection.
      if (skipped && requestedForJob(repo,job.id,state.book,media))
        return {returned:z.json().parse(state)};
      // Withdrawal stops publication, but a fully committed import remains
      // a valid local source if a reader requests the edition again.
      if (cancelled && !state.attached?.parts.every(({part}) => repo.assets.findAssetByProducer(job.id,part)))
        return {withdrawn:true};
      return {};
  }};
}

function inspectionReceipt(release:ReleaseRow, row:BookTorrentBinding|null) {
  if (row && (row.book_id !== release.book_id || !row.releaseIds.includes(release.id)))
    throw new Error("Book inspection binding changed");
  return {v:2 as const,release:release.id,hash:release.info_hash,binding:row && {
    clientId:row.client_id,rootId:row.root_id,rootPath:row.root_path,
    rootToken:row.root_token,relativePath:row.relative_path,
  }};
}

function pinSource(ctx:WorkerContext,job:JobRow,release:ReleaseRow) {
  const grant = ctx.repo.acquisitionParts.source(job,release.id);
  if (!grant || grant.infoHash !== release.info_hash || release.book_id !== job.book_id)
    throw Error("Missing acquisition output");
  const {binding} = bookTransfer(ctx.repo,release);
  return {...inspectionReceipt(release,binding),part:grant.part,registration:binding.registrationId};
}

function boundSource(ctx:WorkerContext,job:JobRow,saved:Attachment["parts"][number]) {
  const {repo} = ctx;
  const source = repo.bookReleases.get(saved.release);
  const grant = repo.acquisitionParts.source(job,saved.release);
  if (!source || !grant || grant.part !== saved.part || source.info_hash !== saved.hash ||
      grant.infoHash !== saved.hash || source.book_id !== job.book_id) throw Error("Book source changed");
  return {source,grant};
}

function bookSources(ctx:WorkerContext,job:JobRow,pin:Attachment,wanted:()=>void) {
  const {repo} = ctx;
  const parts = pin.parts.map(saved => {
    const {source,grant} = boundSource(ctx,job,saved);
    const current = () => {
      assertWorkerActive(ctx);
      wanted();
      if (!repo.assets.findAssetByProducer(job.id,saved.part) && !isDeepStrictEqual(saved,pinSource(ctx,job,source)))
        throw Error("Book transfer changed");
    };
    current();
    return {release:source,payload:grant,assertWanted:current} satisfies BookSource;
  });
  return parts;
}

async function bookObservation(ctx:WorkerContext,job:JobRow,pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>,
  subscribe:(members:{id:string;clientId:string;nativeId:string}[]) =>
    import("@podible/engine/observation").ObservationWait, inspect:()=>void) {
  const {repo} = ctx;
  const parts = bookSources(ctx,job,pin,wanted);
  const imported = (part:number) => !!repo.assets.findAssetByProducer(job.id,part);
  const active = () => parts.forEach(part=>part.assertWanted());
  const members = parts.map(({release:source},i) => {
    const {binding,ref} = bookTransfer(repo,source);
    const part = pin.parts[i]!.part;
    const member = bookMember(repo,binding,active,row => repo.transfers.observe(binding.registrationId,row),ctx.bookTorrentClient);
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
      const part = members.find(m=>repo.releaseHealth.isOfferBlocked({key:"",infoHash:m.source.info_hash}));
      if (part) return new RejectedRelease("blocked",String(part.source.id),part.source.info_hash);
    },
    partial:ready,
    completed(_rows,receipts) {
      const outputs = ready(members,receipts);
      repo.transaction(() => { active(); inspect(); });
      return outputs.length ? outputs : parts;
    },
    online:ctx.downloadNetworkAvailable,canReplace,
  } satisfies Watch<typeof members[number],BookSource>;
}

export function bookImport({ctx,job}:Scope) {
  const {repo} = ctx;
  const release = job.release_id && repo.bookReleases.get(job.release_id);
  if (!release || release.book_id !== job.book_id) throw Error("Missing book import source");
  const payload = {...JSON.parse(job.payload_json ?? "{}"),...repo.acquisitionParts.requireDestination(job)};
  return resume({stage:"inspect",source:{release,payload},ports:{
        ...acquisitionSubject(bookFamily,release.book_id,[release.media_type],"initial",()=>assertWorkerActive(ctx)),
        recovery:bookRecovery(ctx,job,release,payload),
        ...bookImportStages(ctx,job),
  }});
}
