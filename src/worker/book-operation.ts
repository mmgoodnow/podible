import type { Stores } from "../runtime/capabilities";
import type { Access } from "../runtime/store-ports";
import type { WorkerTask } from "./context";
import { bookFamily } from "../media/formats";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { MediaType, ReleaseRow } from "../app-types";
import { bookInputs } from "./acquire";
import { bookRankings, pinned, attached, selection } from "../media/book-ranking";
import { requestedForJob } from "./book-demand";
import type { Scope } from "./acquisition-operation";
import { acquisitionSubject, resume, RejectedRelease, type OutcomeKind } from "@podible/engine/acquisition";
import type { JobRow } from "../app-types";
import type { SealedSource, Watch } from "../media/download-observation";
import { bookRecovery } from "./book-recovery";
import { bookImportStages, type BookSource } from "./imports";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";
import { bookTransfer, bookMember, type BookTorrentBinding } from "../media/book-torrents";
import { pendingBookRegistration } from "./book-registration";

type Attachment = z.infer<typeof attached>;

export type BookProgress = NonNullable<ReturnType<typeof readProgress>>;

function checkpoint(job:JobRow, raw:string|null) {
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

function restore(repo: Access<"rankings">, job:JobRow, media:MediaType, saved:Pin) {
  const page = bookRankings.read(repo.rankings,saved.rankingId,"discovery:"+job.id,{offset:saved.approved?.position ?? 0});
  validate(media,page);
  return {...page,...saved};
}

export function bookSettlement({ctx,claim,job}: Scope<Parameters<typeof pendingBookRegistration>[0] & Stores<"assertBookReservation" | "rankings">>) {
  const state = checkpoint(job,claim.state_json);
  const media = ctx.repo.assertBookReservation(job,true);
  const saved = state.selection;
  if (!media || !saved?.adding) throw new Error("Missing pending registration");
  const plan = restore(ctx.repo,job,media,saved);
  const repair = JSON.parse(job.payload_json!).repairReviewJobId;
  return pendingBookRegistration(ctx,job.id,state.book,media,plan,
    repair ? "recovery" : saved.approved?.assessment ? "upgrade" : "initial");
}

export function bookFacts(scope: Scope<Parameters<typeof bookInputs>[0] & ProgressTask>) {
  const progress = readProgress(scope);
  return progress && bookInputs(scope.ctx,scope.job,progress);
}

type ProgressTask = Parameters<typeof bookObservation>[0] & Stores<"rankings" | "assertBookReservation">
  & { repo: Parameters<typeof requestedForJob>[0] };

function readProgress({ctx,journal,job,active,waits:waitsFor}: Scope<ProgressTask>) {
  const {repo} = ctx;
  const {cursor,phase} = journal;
  const state = checkpoint(job,cursor.state_json);
  if ((phase === "transfer" || phase === "inspection") && !state.attached) throw Error("Missing acquisition outputs");
  const media = repo.assertBookReservation(job);
  if ((phase === "registration") !== !!state.selection?.adding)
    throw Error("Book registration checkpoint changed");
  if (!media && !state.completed) throw Error("Missing book reservation");
  if (!media || state.completed) return null;
  let outcome:OutcomeKind|undefined;
  return {
    media,
    demand:{
      get outcome() { return outcome; },
      wanted:()=>requestedForJob(repo,job.id,state.book,media),
      complete:()=>!!state.attached?.parts.every(({part})=>repo.assets.findAssetByProducer(job.id,part)),
      state:()=>z.json().parse(state),
    },
    get attachment() { return state.attached; },
    restore(pin:Attachment) {
      // Recovery can skip observation entirely for a blocked transfer.
      journal.validateSubscription(() => pin.parts.map(saved => {
        const {source} = boundSource(ctx,job,saved);
        const {binding,ref} = bookTransfer(repo,source);
        if (binding.registrationId !== saved.registration) throw Error("Book transfer changed");
        return {...ref,id:binding.transferId};
      }));
      return pin;
    },
    bind(key:string,position:number,releases:ReleaseRow[]) {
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
      const outstanding = parts.filter((_,i)=>!repo.assets.findAssetByProducer(job.id,pin.parts[i]!.part));
      return outstanding.length ? outstanding : parts;
    },
    observation(pin:Attachment,wanted:()=>void,canReplace:Parameters<typeof bookObservation>[4]) {
      if (!isDeepStrictEqual(state.attached,pin)) throw Error("Book choice changed");
      return bookObservation(ctx,job,pin,wanted,canReplace,
        transfers => waitsFor.group(transfers,z.json().parse(state)),
        () => journal.inspected(state));
    },
    read() {
      const saved = state.selection;
      return saved ? restore(repo,job,media,saved) : undefined;
    },
    save(value:BookPage & Partial<Pin>, settled?:Pin["adding"]) {
      active();
      const prior = state.selection;
      if (!isDeepStrictEqual(prior?.adding,settled))
        throw new Error("Unsettled book registration");
      return repo.transaction(() => {
        validate(media,value);
        const {approved,adding,attempts,baseline,first,context} = value;
        const id = bookRankings.save(repo.rankings,{acquisitionId:"discovery:"+job.id,attempts,baseline,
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

function inspectionReceipt(release:ReleaseRow, row:BookTorrentBinding|null) {
  if (row && (row.book_id !== release.book_id || !row.releaseIds.includes(release.id)))
    throw new Error("Book inspection binding changed");
  return {v:2 as const,release:release.id,hash:release.info_hash,binding:row && {
    clientId:row.client_id,rootId:row.root_id,rootPath:row.root_path,
    rootToken:row.root_token,relativePath:row.relative_path,
  }};
}

function pinSource(ctx: Stores<"acquisitionParts"> & {repo: Parameters<typeof bookTransfer>[0]},job:JobRow,release:ReleaseRow) {
  const grant = ctx.repo.acquisitionParts.source(job,release.id);
  if (!grant || grant.infoHash !== release.info_hash || release.book_id !== job.book_id)
    throw Error("Missing acquisition output");
  const {binding} = bookTransfer(ctx.repo,release);
  return {...inspectionReceipt(release,binding),part:grant.part,registration:binding.registrationId};
}

function boundSource(ctx: Stores<"bookReleases" | "acquisitionParts">,job:JobRow,saved:Attachment["parts"][number]) {
  const {repo} = ctx;
  const source = repo.bookReleases.get(saved.release);
  const grant = repo.acquisitionParts.source(job,saved.release);
  if (!source || !grant || grant.part !== saved.part || source.info_hash !== saved.hash ||
      grant.infoHash !== saved.hash || source.book_id !== job.book_id) throw Error("Book source changed");
  return {source,grant};
}

type BookSources = Parameters<typeof pinSource>[0] & Parameters<typeof boundSource>[0] & WorkerTask<"assets">;
function bookSources(ctx: BookSources,job:JobRow,pin:Attachment,wanted:()=>void) {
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

async function bookObservation(ctx: BookSources & Stores<"transfers" | "transaction" | "releaseHealth">,job:JobRow,pin:Attachment,wanted:()=>void,canReplace:()=>Promise<boolean | {retryInMs:number}>,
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

export function bookImport({ctx,job}: Scope<Parameters<typeof bookRecovery>[0] & Parameters<typeof bookImportStages>[0]>) {
  const {repo} = ctx;
  const release = job.release_id && repo.bookReleases.get(job.release_id);
  if (!release || release.book_id !== job.book_id) throw Error("Missing book import source");
  const payload = {...JSON.parse(job.payload_json ?? "{}"),...repo.acquisitionParts.requireDestination(job)};
  const {recovery,terminal} = bookRecovery(ctx,job,release,payload);
  return resume({release,payload},{
        ...acquisitionSubject(bookFamily,release.book_id,[release.media_type],"initial",()=>assertWorkerActive(ctx)),
        recovery,
        ...bookImportStages(ctx,job),
  },terminal);
}
