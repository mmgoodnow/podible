import { z } from "zod";
import { AcquisitionSuspended } from "@podible/engine/acquisition";
import { admitSeed, assertReadable, type ObservationWait } from "@podible/engine/observation";
import type { FileRecord } from "@podible/engine/item";
import type { Transfer } from "@podible/application/item-command";
import { reuseDigest } from "@podible/application/reuse-digest";
import { providerStep } from "@podible/application/providers";
import { optimisticRegistrationFits, type OptimisticRegistration, type CrossSeedOutcome } from "./cross-seed-state";
import type { ReuseCandidateManifest, ReusePlan } from "./reuse-plan";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "./torrent-client";
import type { seedControls } from "./transfer-controls";
import { ReuseStepFailure } from "./reuse-failure";
import { withRegistrationLock } from "./torrent-use";

type Intent = Pick<OptimisticRegistration,"ref"|"location"|"plan"|"planId">;
type Rejection = Omit<CrossSeedOutcome,"at"|"kind"> & {kind:"unsupported"|"skipped"|"incompatible"};

const continuation = z.object({
  v: z.literal(1), config: z.string(), offer: z.string(), client: z.string(),
  // Accept checkpoints written before provider waits were shared.
  attempted: z.boolean().optional(), holds: z.number().int().min(0).max(3).optional(),
  layout: z.string().nullable(),
}).strict();
type Cursor = z.infer<typeof continuation>;

type Planning = {
  supported():boolean;
  optimistic():boolean;
  approved?():boolean;
  prefiltered():void;
  inUse?(ref:TorrentRef):Promise<boolean>;
  claimed(ref:TorrentRef):boolean;
  owns?(ref:TorrentRef):boolean;
  excluded(hash?:string):boolean;
  fetch():Promise<void>;
  candidate(expected?:string):ReuseCandidateManifest;
  qualify(candidate:ReuseCandidateManifest,files:FileRecord[]|undefined):Promise<ReusePlan>;
  stage(plan:ReusePlan):Promise<{kind:"ready";location:DownloadLocation;wait:number} | Rejection>;
  register(intent:Intent):Promise<void>;
  deferProvider(delay:number,state:Cursor):never;
  deferRegistration(delay:number,state:Cursor):never;
  registration(state:Cursor):void;
};
type Pending = {
  intent:Intent;
  observe():Promise<TorrentSnapshot|"absent">;
  verify?():Promise<void>;
  settle(ref:TorrentRef|null):void;
};
type Live = {
  planning?:Planning;
  current():FileRecord[]|undefined;
  saved():OptimisticRegistration|null;
  outcome():CrossSeedOutcome|undefined;
  blocked(plan:ReusePlan):boolean;
  incompatible(hash:string,planId:string):boolean;
  torrent(ref:TorrentRef):{id:number;transferId:string}|null;
  controls():ReturnType<typeof seedControls>;
  layout():Promise<void>;
  observe(transfer:TorrentRef & {id:string},state:Cursor):ObservationWait;
  record(outcome:CrossSeedOutcome,sources:string[]):void;
  pollMs?:number;
  maxPolls?:number;
};
export type SeedExecution = {
  configuration():string;
  active():void;
  clientId():Promise<string>;
  pending?:Pending;
  live?:Live;
};
type Request = {
  stage:string; state:unknown;
  key:string; hash?:string|null; commandHash:string; transfer?:Transfer;
};

export async function executeSeed(deps:SeedExecution | {finished:true}, request:Request | {stage:string}) {
  if (!("finished" in deps)) {
    if (!("key" in request)) throw Error("Missing seed request");
    await advance(deps,request);
  }
  return {intent:"terminal" as const,transition:request.stage === "settle-add" ? {to:"cancelled" as const} : {to:"done" as const}};
}

async function advance(deps:SeedExecution,{stage,state,key:offerKey,hash:infoHash,commandHash,transfer}:Request) {
  const {pending,live} = deps;
  const settling = stage==="settle-add", watching = stage==="observe-transfer";
  const resume = state===null ? undefined : continuation.parse(state);
  if (watching || settling ? !resume?.layout : stage !== (resume?.layout ? "register" : "plan"))
    throw Error("Invalid seed continuation");
  const expected = deps.configuration();
  const owned = () => {
    deps.active();
    if (deps.configuration()!==expected) throw Error("Reuse configuration changed");
  };
  owned();
  const clientId = await deps.clientId();
  const cursor:Cursor = {v:1,config:expected,client:clientId,offer:reuseDigest([offerKey,commandHash]),layout:null};
  if (resume && (cursor.config !== resume.config || cursor.client !== resume.client || cursor.offer !== resume.offer))
    throw Error("Seed configuration or offer changed");
  const signatureOf = ({ref,location,planId}:Pick<OptimisticRegistration,"ref"|"location"|"planId">) =>
    reuseDigest([ref.clientId,ref.nativeId,location.rootId,location.relativePath,planId]);
  const checkpoint = (layout:string) => ({...cursor,layout});
  const key = (ref:TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
  function validate(intent:Intent) {
    if (transfer && (intent.ref.clientId!==transfer.clientId || intent.ref.nativeId!==transfer.nativeId))
      throw Error("Seed registration changed");
    if (resume?.layout !== signatureOf(intent)) throw Error("Seed registration no longer matches its intent");
  }
  owned();
  if (pending) {
    validate(pending.intent);
    const {ref,plan} = pending.intent;
    if (ref.clientId !== clientId) throw Error("Pending seed changed identity");
    await withRegistrationLock(key(ref),async () => {
      owned();
      const seen = await pending.observe();
      owned();
      if (seen !== "absent" && seen.sizeBytes !== plan.summary.totalBytes) throw Error("Pending seed changed size");
      if (seen !== "absent" && settling) {
        if (!seen.seedOnly || !pending.verify) throw Error("Seed registration changed");
        assertReadable(seen);
        await pending.verify();
        owned();
      }
      pending.settle(seen === "absent" ? null : seen.ref);
    });
  }
  if (settling) return;
  if (!live) throw Error("Missing seed execution");
  const active = () => {
    owned();
    return live.current();
  };
  const files = active();
  function exact(plan:ReusePlan) {
    if (!files) return;
    const used = new Set(plan.bindings.map(binding=>binding.sourceId));
    if (used.size !== files.length || files.some(file=>!used.has(file.id)))
      throw Error("Reuse requires the exact active files");
  }
  const unavailable = (outcome:Rejection) => {
    active();
    live.record({...outcome,at:new Date().toISOString()},[]);
    return "done" as const;
  };
  let saved = live.saved();
  if (saved) { validate(saved); exact(saved.plan); }
  else {
    const progress = live.planning;
    if (watching || !progress) throw Error("Missing seed registration");
    if (progress.approved && !progress.approved()) return unavailable({kind:"skipped",reason:"Offer no longer approved"});
    const foreign = "Torrent identity already belongs to another registered operation";
    const ineligible = (hash?:string):Rejection|undefined => {
      if (progress.excluded(hash)) return {kind:"skipped",reason:"Candidate is a confirmed nuked release",infoHash:hash};
      if (!hash) return;
      const ref = {clientId,nativeId:hash};
      if (progress.owns?.(ref)) return {kind:"skipped",reason:"Target already owns this torrent identity",infoHash:hash};
      if (progress.claimed(ref)) return {kind:"skipped",reason:foreign,infoHash:hash};
    };
    const advertised = infoHash && /^[a-f0-9]{40}$/i.test(infoHash) ? infoHash.toLowerCase() : undefined;
    const early = ineligible(advertised);
    if (early || !progress.supported()) {
      progress.prefiltered();
      return unavailable(early ?? {kind:"unsupported",reason:"Client cannot safely add this paused derived v1 layout"});
    }
    try {
      await providerStep({
        assertOperationActive: active,
        // wait-provider resumes at plan, so a pinned add must wait at register.
        deferProvider: delay => resume?.layout
          ? progress.deferRegistration(delay, checkpoint(resume.layout))
          : progress.deferProvider(delay, cursor),
      }, progress.fetch);
    } catch (error) {
      if (transfer || error instanceof AcquisitionSuspended) throw error;
      return ReuseStepFailure.fail("metainfo", error);
    }
    const candidate = progress.candidate(advertised);
    const hash = candidate.identity.v1;
    if (!hash) throw Error("Missing v1 torrent identity");
    const identity = {clientId,nativeId:hash};
    if (transfer && (transfer.clientId!==clientId || transfer.nativeId!==hash)) throw Error("Seed registration changed");
    const rejected = ineligible(hash);
    if (rejected) return unavailable(rejected);
    const plan = await progress.qualify(candidate,files);
    active();
    exact(plan);
    if (live.blocked(plan)) return unavailable({kind:"skipped",reason:"Reuse source was confirmed nuked after planning"});
    if (plan.status==="rejected" || !plan.summary.likelyReuseBytes)
      return unavailable({kind:"skipped",reason:plan.reasons.join("; ") || "No reusable registered files"});
    if (!progress.optimistic())
      return unavailable({kind:"unsupported",reason:"Optimistic reuse requires persistent no-download protection"});
    if (live.incompatible(hash,plan.id))
      return unavailable({kind:"incompatible",reason:"This candidate and source layout previously failed a client piece check",planId:plan.id});
    const staged = await progress.stage(plan);
    if (staged.kind !== "ready") return unavailable(staged);
    const {location} = staged;
    const intent = {ref:identity,location,planId:plan.id,plan};
    if (!optimisticRegistrationFits(intent))
      return unavailable({kind:"unsupported",reason:"Reuse plan exceeds the 32 MiB ownership record limit"});
    const signature = signatureOf(intent);
    if (resume?.layout && resume.layout !== signature) throw Error("Seed identity or layout changed before registration");
    if ((!transfer && !resume?.layout) || staged.wait > 0) progress.deferRegistration(Math.max(0,staged.wait),checkpoint(signature));
    if (!resume?.layout) progress.registration(checkpoint(signature));
    const stopped = await withRegistrationLock(key(identity),async () => {
      active();
      if (progress.claimed(identity)) return unavailable({kind:"skipped",reason:foreign,infoHash:hash});
      if (live.incompatible(hash,plan.id) || live.blocked(plan)) throw Error("Optimistic reuse source is no longer eligible");
      if (progress.inUse && await progress.inUse(identity)) throw Error("Seed identity already in use");
      active();
      await progress.register(intent);
    });
    if (stopped !== undefined) return stopped;
    saved = live.saved();
    if (!saved || saved.planId !== intent.planId || saved.ref.clientId !== identity.clientId ||
        saved.ref.nativeId !== identity.nativeId || saved.location.relativePath !== location.relativePath ||
        saved.location.rootId !== location.rootId) throw Error("Seed registration changed");
  }
  const {ref:identity,plan} = saved;
  if (saved.status !== "monitoring") {
    const outcome = live.outcome();
    if (outcome?.kind !== "incompatible" || outcome.planId !== saved.planId || outcome.infoHash !== identity.nativeId ||
        outcome.torrentId !== saved.torrentId || !live.incompatible(identity.nativeId,saved.planId))
      throw Error("Seed removal evidence changed");
    if (saved.status === "removing") {
      await live.layout();
      await withRegistrationLock(key(identity), () => live.controls().reconcileMismatch());
      active();
      if (live.saved()?.status !== "removed") throw Error("Seed removal is pending");
    }
    active();
    return;
  }
  active();
  const torrent = live.torrent(identity);
  if (identity.clientId !== clientId || plan.candidate.identity.v1 !== identity.nativeId ||
      !torrent || saved.torrentId !== torrent.id || (transfer && torrent.transferId !== transfer.id) ||
      saved.planId !== plan.id)
    throw Error("Seed registration changed");
  await live.layout();
  const result = await admitSeed({...live.controls(),
    wait:live.observe({...saved.ref,id:torrent.transferId},checkpoint(signatureOf(saved))),
    delay:live.pollMs,limit:live.maxPolls});
  active();
  const size = plan.summary.totalBytes;
  live.record({
    ...result,at:new Date().toISOString(),infoHash:identity.nativeId,torrentId:torrent.id,
    planId:plan.id,verification:"assumed",
    ...(result.kind === "seeding" && {totalBytes:size,reusedBytes:size,downloadedBytes:0}),
  },plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
}
