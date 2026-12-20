import { resolveReleaseIndexes } from "./rules";
import type { FileRecord, Listing, Inspection as Assessment } from "./item";
import { itemKey, itemScope, type ItemPolicy, type ItemScope, type PolicyEvidence, type LibraryItemRef } from "./item";
import { type Choice, type Member, type replacementAvailable, remainingPositions, searchWindow, type CandidateHistory, type RankingCursor, type Discovery } from "./choices";

// These are in-memory transitions, not new journal entries. An exception (including
// a suspended workflow) must escape, never become a reason to try another release.
export const rejectionReasons = ["blocked","oversize","capacity","coverage","unsupported",
  "reuse","stalled","missing-transfer","invalid-files","wrong-file","not-improved"] as const;
export type RejectionReason = typeof rejectionReasons[number];

export class AcquisitionSuspended extends Error {}

export class RejectedRelease {
  constructor(readonly reason: RejectionReason, readonly key: string, readonly hash?: string, readonly detail?: string) {
    if (!key.trim()) throw new Error("Missing rejected release identity");
  }
}

// Only after settling the pinned add, never from a release-health check alone.
export class ReconciledRejection extends RejectedRelease {
  constructor(reason: "blocked" | "reuse" | "capacity", key: string, hash: string,
    readonly reconciliation: "bound" | "absent", detail?: string) {
    super(reason, key, hash, detail);
    if (reconciliation !== "absent" && (reconciliation !== "bound" || reason === "capacity"))
      throw new Error("Invalid registration reconciliation");
  }
}

type Outcome<T> = Promise<T | RejectedRelease | "done">;
type Selection<T> = Promise<T | "retry" | "done">;
export type Evidence<F extends (...args: never[]) => unknown> = Exclude<Awaited<ReturnType<F>>, string | RejectedRelease | NoMatch>;

export type RecoveryAction = "next" | "stop";
export function substitution(facts:{fixed:boolean;directed:boolean;automatic():boolean;requested():boolean}) {
  return !facts.fixed && (facts.directed || (facts.automatic() && facts.requested())) ? "allowed" : "fixed";
}
export type RejectionEffects = {
  fixed?:boolean;
  groupKey?:string;
  clearAbsentRegistration?():void;
  clear?():void;
  group?():{key:string;members:{key:string;hash:string;fail(message:string):void}[]}|undefined;
  rejection?(failure:RejectedRelease):{offer:RejectedRelease;save?(action:RecoveryAction):Choice|void};
};

// A failed member invalidates its selected group. Never exclude an otherwise
// usable member of a different edition merely because their sources overlap.
export function recordRejection(history:CandidateHistory, effects:RejectionEffects, failure:RejectedRelease, action:RecoveryAction) {
  const group = effects.group?.();
  const {offer,save} = effects.rejection?.(failure) ?? {offer:failure};
  const rejected = group ? new RejectedRelease(offer.reason,group.key,
    group.members.length === 1 ? offer.hash : undefined,offer.detail) : offer;
  return history.record(rejected,action,committed => {
    group?.members.find(m=>m.key === offer.key || (offer.key === group.key && offer.hash === m.hash))
      ?.fail(offer.detail ?? offer.reason);
    effects.clear?.();
    return save?.(committed);
  });
}

export type RejectionPolicy = {
  transaction(decide: () => "done" | "retry"): "done" | "retry";
  substitution: "fixed" | "allowed";
  clearAbsentRegistration?(): void;
  record(rejection: RejectedRelease, action: RecoveryAction): RecoveryAction;

};

// Resolve the domain roster once per turn. Only storage can supply active
// versions and demand; catalog metadata cannot grant a writer extra items.
export function acquisitionSubject<P extends ItemPolicy<PolicyEvidence>>(
  family:P, catalogId:string|number, evidence:Parameters<P["catalog"]>[1],
  demand:ItemScope | ItemScope["action"], assertActive:()=>void,
) {
  const work = family.catalog(catalogId,evidence);
  const scope = itemScope(work,typeof demand === "string" ? demand : demand.action);
  if (typeof demand !== "string") {
    if (work.workId !== demand.workId || work.items.length !== demand.items.length)
      throw Error("Catalog scope no longer matches demand");
    scope.items = scope.items.map((item,i) => {
      const saved = demand.items[i]!;
      if (item.id !== saved.id || item.format !== saved.format || item.policyKey !== saved.policyKey)
        throw Error("Catalog item no longer matches demand");
      return {...item,wanted:saved.wanted,active:saved.active,files:saved.files};
    });
  }
  const byId = new Map(scope.items.map(item=>[item.id,item]));
  const items = scope.items.map(item=>item.id);
  function member(id:string) {
    const item = byId.get(id);
    if (!item) throw Error("Unknown acquisition item");
    return item;
  }
  const subject = {
    family,scope,items,assertActive,
    rank(offers:readonly Listing[], evidence:Parameters<P["rank"]>[2]) {
      const groups = family.rank(scope,offers,evidence);
      const claimed = new Set<number>();
      for (const indexes of groups) {
        if (!indexes.length) throw Error("Empty release selection");
        resolveReleaseIndexes(offers,indexes,claimed);
      }
      return groups;
    },
    assess(id:string, parts:readonly Listing[], inspected:Assessment, evidence:Parameters<P["assess"]>[3]) {
      return family.assess(member(id),parts,inspected,evidence) as ReturnType<P["assess"]>;
    },
    coverage(files:readonly FileRecord[], evidence:Parameters<P["coverage"]>[2]) {
      const available = new Set(files.map(file=>file.id));
      if (available.size !== files.length) throw Error("Import received a duplicate file");
      const rows = family.coverage(scope,files,evidence) as ReturnType<P["coverage"]>;
      for (const {itemId,fileIds} of rows) {
        member(itemId);
        if (!fileIds.length || fileIds.some(id=>!available.has(id)) || new Set(fileIds).size !== fileIds.length)
          throw Error("Import selected an unknown or duplicate file");
      }
      return rows;
    },
    publication(id:string, destination:string, evidence:Parameters<P["publication"]>[2]) {
      const name = family.publication(member(id).id,destination,evidence);
      if (!name.trim()) throw Error("Missing publication destination");
      return name;
    },
  };
  checkScope(subject);
  return subject;
}

type Scope = {
  items: readonly (LibraryItemRef | string)[];
  assertActive(): void;
  recovery?: RejectionPolicy;
  settle?:ReturnType<typeof settlement>;
  delegated?:boolean;
};

async function recover(scope: Scope, rejection: RejectedRelease): Promise<"done" | "retry"> {
  const policy = scope.recovery;
  if (!policy) throw new Error("No replacement policy for this acquisition");
  // A returning request must either join the surviving reservation or see
  // it already released. Never read permission outside the decision write.
  return policy.transaction(() => {
    scope.assertActive();
    const action = policy.substitution === "allowed" ? "next" : "stop";
    const committed = policy.record(rejection,action);
    if (committed === "next" && action !== "next") throw new Error("Unauthorized acquisition replacement");
    // Once the client proves absence, consume the pending add with the
    // rejection. A restart must not treat it as another instruction to add.
    if (rejection instanceof ReconciledRejection && rejection.reconciliation === "absent")
      policy.clearAbsentRegistration?.();
    if (committed === "next" && !scope.delegated) return "retry";
    scope.settle?.(committed === "next" ? "continued" : "fixed",rejection.reason);
    return "done";
  });
}

type Import<S, I, V> = {
  inspect(source: S): Outcome<I>;
  // Both paths return evidence for the same publisher used after import.
  // Only the staged version can take precedence over an in-flight transfer.
  stagedVersion?(): Promise<V | undefined>;
  reusableVersions?(): Iterable<V>;
  fileReview?: {
    policy(inspection:I): { initial:"none"|"optional"|"required"; onInvalid:boolean };
    select(inspection:I, failure?:RejectedRelease): Promise<I | RejectedRelease | null>;
  };
  claim(inspection: I): Outcome<V>;
  publish(version: V): Promise<"done">;
};

type Source = { key: string; infoHash: string };
export type RegistrationProof = Source & {proof:"bound"|"absent"; stopped?:boolean};
type Pending = Source & {
  // Some stores must bind an interrupted member before the group can
  // continue. Others return the reconciliation with the attachment.
  reconcile?():Promise<RegistrationProof>;
};

// Checkpoints are evidence of effects, not instructions from the family.
// The position belongs to the whole release. A retained source never uses
// a search position, and can disappear from discovery while being inspected.
type Located<A,T> = Source & { position: number; read(attempt: A): T | Promise<T> };
type Inspected<A,S> = Source & {
  position: number | { retained(attempt: A): boolean };
  validate?(): void;
} & ({read(): S | Promise<S>} | {inventory():readonly S[]});
type Checkpoints<A,R,D,S> = {
  history?: Pick<CandidateHistory,"find" | "assertSelection">;
  registration?: Located<A,R> & Pending | null;
  transfer?: Located<A,D> | null;
  inspection?: Inspected<A,S> | null;
};

export type Cursor = Exclude<RankingCursor,{kind:"stop"}>;

type Offer = {key:string;infoHash?:string|null};
export type Approval =
  | { retained:true }
  | { existing:string; groupKey?:string }
  | {
      checkpoint:{ save(member:{position:number; key:string; rankingId:string; transferId?:string}, assessment?:unknown):void };
      position:number;
      groupKey?:string;
      transferId?:string;
      assessment?:unknown;
      pin():string | undefined;
    };

// An ordered ranking uses absolute positions in history and local offsets in
// the saved page. A probe never changes the selected member.
type Probe<T,I> = Parameters<typeof replacementAvailable<T,I>>[0];
type Review<T> = { current:T; remaining:readonly T[]; reviewSaved?:Probe<T,never>["reviewSaved"]; retain?(choices:T[]):Choice|void };
type Checkpoint = Extract<Approval,{pin:unknown}>["checkpoint"] & {history:CandidateHistory;cursor():RankingCursor};
type Reservation = {existing?:string; transferId?:string; groupKey?:string; assessment?:unknown; pin():string};
type Selected = Extract<ReturnType<CandidateHistory["cursor"]>,{kind:"resume"}>["choice"];

export function reviewedChoices<T,I=never>(choices:readonly T[] | ((selected:Selected)=>Review<T>), policy:{
  probe(input:Probe<T,I>):ReturnType<typeof replacementAvailable<T,I>>;
  resume?:Checkpoint["cursor"];
  first?:number; offset:number; end?():number|undefined;
  fixed:boolean; checkpoint:Checkpoint;
  coverage?(position:number):Probe<T,I>["coverage"];
} & Pick<Probe<T,I>,"members"|"eligible"|"search"|"retain">) {
  const {first=0,offset,resume=policy.checkpoint.cursor,members,eligible,search,retain} = policy;
  const {history} = policy.checkpoint;
  let rows = typeof choices === "function" ? [] : choices;
  let start = first;
  let restored = false;
  function window(position:number):Review<T> {
    const index = position-start, current = rows[index];
    if (current === undefined) throw Error("Mismatched selection checkpoint");
    return {current,remaining:rows.slice(index+1),retain};
  }
  function select(index:number,cursor:Cursor) {
    const position = first+index, loaded = restored;
    if (cursor.kind === "resume" && cursor.position !== position) throw Error("Mismatched selection checkpoint");
    const {current:choice,remaining} = window(position);
    return {choice,restored:loaded,remaining,approve({existing,groupKey,...reservation}:Reservation):Approval {
      if (cursor.kind === "resume") {
        const selected = cursor.choice;
        if (loaded) existing ??= selected.rankingId;
        if (selected.rankingId !== existing || selected.key !== (groupKey ?? members(choice)[0]?.key) ||
            selected.transferId !== reservation.transferId || history.find(selected.key))
          throw Error("Mismatched selection checkpoint");
      }
      if (existing) return {existing,groupKey};
      return {checkpoint:policy.checkpoint,position,groupKey,...reservation};
    }};
  }
  return {
    select,
    discovery:{first:first+offset,resume,attempt:(position:number)=>position-first,
      get end() {return policy.end?.() ?? (typeof choices === "function" ? undefined : first+rows.length);}},
    async prepare(position:number,cursor:Cursor,accept:(row:T)=>boolean,search:()=>Promise<T[]>) {
      if (typeof choices !== "function") return;
      start = position;
      const page = cursor.kind !== "fresh" && cursor.position === position && choices(cursor.choice);
      rows = !page ? [] : cursor.kind === "resume" ? [page.current] : policy.fixed ? [] : page.remaining.filter(accept);
      restored = !!rows.length;
      if (!restored) rows = await search();
    },
    async canReplace(position:number,observed:Member[] = []) {
      if (policy.fixed || !remainingPositions(position+1)) return false;
      const cursor = resume();
      if (cursor.kind !== "resume" || cursor.position !== position) return false;
      const {choice} = cursor;
      const page = typeof choices === "function" ? choices(choice) : window(position);
      let commit:(()=>Choice|void)|undefined;
      const result = await policy.probe({position,allowed:true,members,eligible,search,reviewSaved:page.reviewSaved,
        end:policy.end?.(),coverage:policy.coverage?.(position),
        current:[...members(page.current),...observed],remaining:page.remaining,
        stage(rows,write) {
          if (rows.length === page.remaining.length && rows.every((row,i)=>row === page.remaining[i])) return;
          commit = write ? () => { write(rows); } : () => page.retain?.(rows);
        },
      });
      const latest = resume();
      if (latest.kind !== "resume" || latest.choice.cursor !== choice.cursor) return false;
      if (result === true && commit) history.prepareReplacement(choice,commit);
      return result;
    },
  };
}

export type Proposal<R> = {
  release:R;
  parts:readonly Offer[];
  approval:Approval;
};
export type Admission = {
  transaction(write:()=>RejectedRelease|undefined):RejectedRelease|undefined;
  blocked(part:Offer):boolean;
};

// Selection may span provider calls. No client effect may start on stale
// evidence. An interrupted registration instead reconciles its original pin.
function approve<R>(scope: Scope & {admission:Admission}, proposal:Proposal<R>, cursor:Cursor) {
  const rejection = scope.admission.transaction(() => {
    scope.assertActive();
    if (!proposal.parts.length) throw new Error("Missing proposed release");
    for (const part of proposal.parts) {
      if (!part.key.trim()) throw new Error("Missing release identity");
      if (scope.admission.blocked(part)) return new RejectedRelease("blocked",part.key,part.infoHash ?? undefined);
    }
    const {approval,parts} = proposal;
    if (cursor.kind === "resume" && (!("existing" in approval) ||
        approval.existing !== cursor.choice.rankingId || (approval.groupKey ?? parts[0]!.key) !== cursor.choice.key))
      throw new Error("Cannot substitute an unsettled selection");
    if ("retained" in approval) return undefined;
    const rankingId = "existing" in approval ? approval.existing : approval.pin();
    if (typeof rankingId !== "string" || !/^[a-f0-9]{64}$/.test(rankingId))
      throw new Error("Missing approved ranking");
    if ("existing" in approval) return undefined;
    const key = parts.length > 1 && approval.groupKey ? approval.groupKey : parts[0]!.key;
    const saved = approval.checkpoint.save({position:approval.position,key,rankingId,transferId:approval.transferId},approval.assessment);
    if (saved !== undefined) throw new Error("Approval must commit synchronously");
    return undefined;
  });
  return rejection ?? proposal.release;
}

export class NoMatch {
  constructor(readonly reason:string) {}
}

type FailedSource = {key:string;hash:string};
export type OutcomeKind = "fulfilled"|"withdrawn"|"held"|"fixed"|"exhausted"|"continued";
export type Terminal = {
  transaction(write:()=>void):void;
  closed?():boolean;
  facts?():{withdrawn?:boolean;held?:boolean;fulfilled?:boolean};
  required?:()=>Error;
  record?(result:OutcomeKind,reason?:string):void;
  close(result:OutcomeKind):void;
  continuation?:{
    items:readonly string[];
    split?:{history:CandidateHistory;missing():ReadonlySet<string>};
    enqueue(items:readonly string[],excluded:FailedSource[],reason?:string):void;
  };
};

// Resolve live owners inside the same transaction as closing the old writer.
// An item with no remaining requester cannot grant authority to a new job.
export function continueItems<I,O,J>(target:{
  owners():ReadonlyMap<I,readonly O[]> | null | undefined;
  request:O;
  enqueue(owner:O,ids:I[],excluded?:FailedSource[]):J[];
  link(job:J):void;
}, ids:readonly I[], excluded?:FailedSource[]) {
  const claims = target.owners(), groups = new Map<O,I[]>();
  for (const id of ids) {
    const owner = claims ? claims.get(id)?.[0] : target.request;
    if (owner !== undefined) groups.set(owner,[...groups.get(owner) ?? [],id]);
  }
  for (const [owner,members] of groups)
    for (const job of target.enqueue(owner,members,excluded)) target.link(job);
}

// Recheck demand at acknowledgement, not before an asynchronous inspection.
export function remainingDemand(facts?:{outcome?:OutcomeKind;wanted():boolean;complete():boolean}) {
  if (facts?.outcome === "withdrawn" && facts.wanted()) return "resume";
  if ((facts?.outcome === "withdrawn" || facts?.outcome === "held") && !facts.complete()) return "cancel";
}

export function settlement(end?:Terminal) {
  let settled = false;
  return (result:"fulfilled"|"fixed"|"exhausted"|"continued",reason?:string) => {
    if (settled || !end) return "done" as const;
    settled = true;
    end.transaction(() => {
      if (end.closed?.()) return;
      const facts = end.facts?.();
      const outcome = facts?.withdrawn ? "withdrawn" : facts?.fulfilled ? "fulfilled" :
        facts?.held ? "held" : facts?.fulfilled === false ? "exhausted" : result;
      const next = end.continuation;
      const split = outcome === "exhausted" && next?.split;
      const groups = split && split.history.splitAfterStall("splittable",next!.items,split.missing());
      if (outcome === "exhausted" && !groups && end.required) throw end.required();
      const final = groups ? "continued" : outcome;
      end.record?.(final,reason);
      // A delegated writer transfers its grant before cancellation. Splitting
      // a group must release the overlapping parent footprint first.
      if (outcome === "continued") {
        if (!next) throw Error("Missing continuation destination");
        next.enqueue(next.items,[],reason);
      }
      end.close(final);
      if (groups) for (const ids of groups.groups) next!.enqueue(ids,groups.stalled,reason);
    });
    return "done" as const;
  };
}

type AlternativesAfterMiss<A,R> = {
  scoped:boolean;
  retained():Promise<A[]>;
  nearby(attempt:A,reason:string):AsyncIterable<{covered:readonly string[];proposal:Proposal<R>}>;
};

export type AcquisitionPage<A, R, D, S, I, V> = Scope & Import<S,I,V> & {
  attach(release:R, settlement?:RegistrationProof):Outcome<D>;
  download(attachment:D):Outcome<{ready:readonly S[]; park?:()=>never}>;
  admission: Admission;
  discovery: Discovery<A>;
  select(attempt: A, cursor:Cursor): Selection<Proposal<R> | RejectedRelease | NoMatch>;
  fallback?: AlternativesAfterMiss<A,R>;
  terminal?:Terminal;
  failed?(error:unknown):Promise<void>;
  checkpoints?: Checkpoints<A,R,D,S>;
};

function checkScope(scope: Scope) {
  const keys = new Set(scope.items.map(item => typeof item === "string" ? item : itemKey(item)));
  if (!keys.size || keys.size !== scope.items.length) throw new Error("Expected distinct acquisition items");
  scope.assertActive();
}

type Stage = "inspect" | "register" | "resume" | "observe" | "select" | "claim" | "publish";
export type Program<T = "done"> = AsyncGenerator<Stage,T,void>;

// Yield the actual transitions, never executable callbacks supplied by a family.
export async function drive<T>(program: Program<T>, observe?: (stage:Stage) => void): Promise<T> {
  let next = await program.next();
  while (!next.done) {
    observe?.(next.value);
    next = await program.next();
  }
  return next.value;
}

async function* register(page:Page, release:unknown, pending?:Pending):Program<"done"|"retry"> {
  yield "register";
  page.assertActive();
  const settled = await pending?.reconcile?.();
  if (pending?.reconcile) {
    if (!settled || settled.key !== pending.key || settled.infoHash.toLowerCase() !== pending.infoHash.toLowerCase() ||
        (settled.proof !== "absent" && settled.proof !== "bound"))
      throw Error("Cannot reconcile pending registration");
    page.assertActive();
  }
  const result = await page.attach(release,settled);
  if (result === "done") return result;
  if (!(result instanceof RejectedRelease)) return yield* observe(page,result);
  if (pending && !settled && (!(result instanceof ReconciledRejection) || result.key !== pending.key ||
      result.hash?.toLowerCase() !== pending.infoHash.toLowerCase()))
    throw Error("Cannot reconcile pending registration");
  return recover(page,result);
}

async function* observe(page:Page, attachment:unknown):Program<"done"|"retry"> {
  yield "observe";
  page.assertActive();
  const result = await page.download(attachment);
  if (result instanceof RejectedRelease) return recover(page,result);
  if (result === "done") return result;
  return yield* inspectBatch(page,result);
}

async function* inspectBatch<S,I,V>(ports:Scope & Import<S,I,V>,batch:{ready:readonly S[];park?:()=>never}):Program<"done"|"retry"> {
  if (!batch.ready.length) throw new Error("No acquisition outputs");
  for (const source of batch.ready) {
    yield "inspect";
    checkScope(ports);
    const result = yield* importSource(ports,source);
    if (result instanceof RejectedRelease) return recover(ports,result);
  }
  if (batch.park) return batch.park();
  return "done";
}

// A rejected part disqualifies the whole selection. Only the outer controller
// can advance the ranking, including after an interrupted inspection.
async function* importSource<S,I,V>(ports:Scope & Import<S,I,V>,source:S):Program<"done"|RejectedRelease> {
  const evidence = await ports.inspect(source);
  if (evidence instanceof RejectedRelease) return evidence;
  if (evidence === "done") return "done";
  const review = ports.fileReview;
  const policy = review?.policy(evidence);
  let selected = null;
  if (review && policy && policy.initial !== "none") {
    ports.assertActive();
    selected = await review.select(evidence);
    if (selected instanceof RejectedRelease) return selected;
    if (selected === null && policy.initial === "required") throw new Error("Missing required file selection");
  }
  yield "claim";
  ports.assertActive();
  let version = await ports.claim(selected ?? evidence);
  if (version instanceof RejectedRelease && version.reason === "invalid-files" &&
      selected === null && policy?.onInvalid && review) {
    yield "inspect";
    ports.assertActive();
    const retry = await review.select(evidence,version);
    if (retry instanceof RejectedRelease) return retry;
    if (retry === null) return version;
    yield "claim";
    ports.assertActive();
    version = await ports.claim(retry);
  }
  if (version instanceof RejectedRelease) return version;
  if (version === "done") return "done";
  return yield* publish(ports,version);
}

type Publisher<V,T> = Scope & { publish(version:V): Promise<T> };

async function* publish<V,T>(ports:Publisher<V,T>, version:V): Program<T> {
  yield "publish";
  checkScope(ports);
  return ports.publish(version);
}

// The intermediate types are paired at construction. The dispatcher only
// needs the terminal type; no plan can supply a generator or continuation.
type Page = AcquisitionPage<unknown,unknown,unknown,unknown,unknown,unknown>;
type Ranking = { page:Page; refill?(first:number):Promise<Page|null> };
type Inspection = {intent:"inspect";source:unknown;ports:Scope & Import<unknown,unknown,unknown>};
type Inventory = Publisher<unknown,"done"|undefined> & {
  checkpoints?:Page["checkpoints"];
  stagedVersion?():Promise<unknown>;
  reusableVersions?():Iterable<unknown>;
};
type Snapshot = {
  ranking:{rules:string;first?:number;backup:boolean};
  approved?:{submitted?:readonly unknown[]};
  adding?:unknown;
};

// A submitted member pins the entire edition. Only an untouched page may
// be invalidated by new preferences, and only a saved page can be widened.
export async function snapshotRanking<T extends Snapshot>(input:{
  saved?:T; rules:string; fixed:boolean; attached:boolean; history:CandidateHistory;
  eligible():boolean;
  load(first:number,saved:T|undefined,tail:{replacement?:T}):Promise<Page|null>;
}):Promise<Ranking|null> {
  let {saved} = input;
  const {fixed,history,eligible,load} = input;
  if (!saved?.adding && !eligible()) return null;
  if (saved && saved.ranking.rules !== input.rules && !saved.approved?.submitted?.length && !saved.adding) {
    if (fixed) return null;
    saved = undefined;
  }
  const first = saved ? saved.ranking.first ?? 0 : history.recovering ? history.checkpoint?.position ?? 0 : 0;
  if (!saved?.adding && !remainingPositions(first)) return null;
  const widen = saved && (saved.ranking.backup || (!first && (input.attached || history.recovering)));
  const tail:{replacement?:T} = {};
  const page = await load(first,saved,tail);
  if (!page) return null;
  return {page,refill:fixed ? undefined : async position => {
    if ((!tail.replacement && !widen) || !eligible()) return null;
    const next = tail.replacement;
    delete tail.replacement;
    return load(position,next,tail);
  }};
}

export type AcquisitionPlan = Inspection |
  {intent:"offers"; inventory?:Inventory; terminal?:Terminal; ranking?():Promise<Ranking|null>};

export function resume<S,I,V>(source:S,ports:Scope & Import<S,I,V>,terminal?:Terminal):Inspection {
  return {intent:"inspect",source,ports:{...ports,delegated:!!terminal,settle:settlement(terminal)}};
}

export function prepared<A,R,D,S,I,V>(page:AcquisitionPage<A,R,D,S,I,V>,
  refill?:(first:number)=>Promise<AcquisitionPage<A,R,D,S,I,V>|null>) {
  return {intent:"offers" as const,inventory:page,terminal:page.terminal,ranking:async () => ({page,refill})};
}

function checkpoint(receipts?:Page["checkpoints"]) {
  const {registration,transfer,inspection} = receipts ?? {};
  if ([registration,transfer,inspection].filter(Boolean).length > 1) throw Error("Conflicting acquisition checkpoints");
  return {registration,transfer,inspection,saved:registration ?? transfer ?? inspection};
}

export async function* fulfill(plan:AcquisitionPlan):Program {
  if (plan.intent === "inspect") {
    if ((yield* inspectBatch(plan.ports,{ready:[plan.source]})) === "retry") throw new Error("A delegated writer cannot select a replacement");
    return "done";
  }
  const {inventory} = plan;
  const settle = settlement(plan.terminal);
  const prior = checkpoint(inventory?.checkpoints);
  if (inventory) {
    checkScope(inventory);
    const staged = await inventory.stagedVersion?.();
    inventory.assertActive();
    if (staged !== undefined) {
      if (prior.registration) throw Error("Publication conflicts with a pending registration");
      yield* publish(inventory,staged);
      return settle("fulfilled");
    }
    const local = prior.saved ? undefined : inventory.reusableVersions?.();
    for (const version of local ?? []) {
      if ((yield* publish(inventory,version)) === "done") return settle("fulfilled");
    }
    inventory.assertActive();
  }
  const ranking = await plan.ranking?.();
  if (!ranking) return settle("exhausted");
  let {page,refill} = ranking;
  for (;;) {
    let outcome;
    try {
      const receipts = page.checkpoints === inventory?.checkpoints ? prior : checkpoint(page.checkpoints);
      outcome = yield* candidates({...page,settle},receipts);
    } catch (error) {
      if (error instanceof AcquisitionSuspended || !page.failed) throw error;
      await page.failed(error);
      return settle("exhausted");
    }
    if (outcome === "done") return settle("fulfilled");
    page.assertActive();
    if (outcome instanceof NoMatch) return settle("exhausted",outcome.reason);
    // A fresh search, fixed choice or interrupted turn cannot recurse.
    if (!refill || page.recovery?.substitution !== "allowed") return settle("exhausted");
    const {first = 0,end} = page.discovery;
    if (end === undefined || end <= first || end-first > remainingPositions(first))
      throw Error("Invalid reviewed ranking length");
    const next = remainingPositions(end) ? await refill(end) : null;
    if (!next) return settle("exhausted");
    if (next.discovery.first !== end) throw Error("Replacement ranking changed search position");
    page = next;
    refill = undefined;
  }
}

async function* candidates(adapter:Page,receipts:ReturnType<typeof checkpoint>): Program<"done"|"exhausted"|NoMatch> {
  checkScope(adapter);
  const substitution = adapter.recovery?.substitution ?? "allowed";
  const {checkpoints} = adapter;
  const {registration,transfer,inspection,saved} = receipts;
  const location = saved?.position;
  const pinned = typeof location === "number" ? location : undefined;
  let end = adapter.discovery.end;
  let queue = searchWindow(adapter.discovery,substitution,pinned);
  const attempts = queue.map(row => row.attempt);
  let start = 0;
  if (saved && checkpoints) {
    if (!saved.key?.trim() || !saved.infoHash?.trim()) throw new Error("Missing recovery identity");
    if (pinned !== undefined) {
      if (attempts[0] == null || attempts.lastIndexOf(attempts[0]!) !== 0)
        throw new Error("Missing or ambiguous recovery attempt");
      checkpoints.history?.assertSelection(pinned,saved.key);
      start = 1;
    } else {
      if (!inspection || !location || typeof location !== "object")
        throw new Error("Missing recovery position");
      const matches = (adapter.discovery.retained ?? []).filter(location.retained);
      if (matches.length > 1) throw new Error("Ambiguous retained source");
      start = matches.length ? attempts.indexOf(matches[0]!) + 1 : 0;
    }
    adapter.assertActive();
    // An add without a reply must reconcile before applying exclusions.
    if (registration) {
      const release = await registration.read(attempts[0]);
      if ((yield* register(adapter,release,registration)) === "done") return "done";
    } else {
      const attachment = await transfer?.read(attempts[0]);
      yield "resume";
      adapter.assertActive();
      inspection?.validate?.();
      const {key,infoHash} = saved;
      const failure = checkpoints.history?.find(key,infoHash) ??
        (adapter.admission.blocked({key,infoHash}) && new RejectedRelease("blocked",key,infoHash));
      const result = failure ? await recover(adapter,failure) : inspection
        ? yield* inspectBatch(adapter,{ready:"inventory" in inspection ? inspection.inventory() : [await inspection.read()]})
        : yield* observe(adapter,attachment);
      if (result === "done") return result;
    }
  }
  adapter.assertActive();
  for (let position = start; ; position++) {
    // A stalled choice can reveal another page, or replace the unused tail.
    // Never rebuild a window with local insertions from a numeric offset.
    if (adapter.discovery.end !== end) {
      if (queue.some(entry => entry.position === null)) throw Error("Cannot replace retained discovery entries");
      end = adapter.discovery.end;
      queue = searchWindow(adapter.discovery,substitution,pinned);
    }
    if (position >= queue.length) break;
    if (position > start && substitution === "fixed") break;
    const entry = queue[position]!;
    const cursor = adapter.discovery.resume?.() ?? {kind:"fresh"};
    if (cursor.kind === "stop") return "done";
    if (cursor.kind === "resume" && entry.position === null) continue;
    if (cursor.kind !== "fresh" && entry.position !== null) {
      if (entry.position < cursor.position) continue;
      if (cursor.kind === "resume" && entry.position !== cursor.position)
        throw new Error("Unsettled release selection");
    }
    adapter.assertActive();
    if (adapter.discovery.prepare) {
      await adapter.discovery.prepare(entry.attempt,cursor);
      adapter.assertActive();
    }
    yield "select";
    adapter.assertActive();
    let selected = await adapter.select(entry.attempt,cursor);
    if (selected instanceof NoMatch) {
      const {fallback} = adapter;
      if (!fallback || substitution === "fixed") return selected;
      const retained = await fallback.retained();
      adapter.assertActive();
      if (retained.length) {
        queue.splice(position+1,0,...retained.map(attempt=>({position:null,attempt})));
        continue;
      }
      for await (const row of fallback.nearby(entry.attempt,selected.reason)) {
        adapter.assertActive();
        const covered = new Set(row.covered);
        if (adapter.items.every(item=>covered.has(typeof item === "string" ? item : itemKey(item)))) {
          selected = row.proposal;
          break;
        }
      }
      if (selected instanceof NoMatch) {
        adapter.assertActive();
        if (entry.position !== null && ((entry.position === 0 && fallback.scoped) ||
            entry.position + 1 < (end ?? 0))) continue;
        return selected;
      }
    }
    if (selected === "done") return "done";
    if (selected === "retry") continue;
    const release = selected instanceof RejectedRelease ? selected : approve(adapter,selected,cursor);
    if (release instanceof RejectedRelease) {
      if (await recover(adapter,release) === "done") return "done";
      continue;
    }
    if ((yield* register(adapter,release)) === "done") return "done";
  }
  return "exhausted";
}
