import { resolveReleaseIndexes } from "./rules";
import type { FileRecord, Listing, Inspection as Assessment } from "./item";
import { itemKey, type ItemPolicy, type ItemScope, type PolicyEvidence, type LibraryItemRef } from "./item";
import { type Choice, type Member, replacementAvailable, remainingPositions, searchWindow, type CandidateHistory, type RankingCursor, type Discovery } from "./choices";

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
  constructor(reason: "blocked" | "oversize" | "reuse" | "capacity", key: string, hash: string,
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
  scope:ItemScope, assertActive:()=>void,
) {
  const work = family.catalog(catalogId,evidence);
  if (work.workId !== scope.workId || work.items.length !== scope.items.length)
    throw Error("Catalog scope no longer matches demand");
  const byId = new Map(scope.items.map(item=>[item.id,item]));
  const items = work.items.map(({id,format,policyKey}, index) => {
    const saved = scope.items[index]!;
    if (saved.id !== id || saved.format !== format || saved.policyKey !== policyKey ||
        typeof saved.wanted !== "boolean" || (saved.active === null) !== !saved.files.length)
      throw Error("Catalog item no longer matches demand");
    return id;
  });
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
type Checkpoint = Extract<Approval,{pin:unknown}>["checkpoint"] & {history:CandidateHistory;cursor():RankingCursor};
export type ReviewWindow<T> = {first:number; position:number; attempts:T[]; index:number};
type Reviewed<T> = Omit<ReviewWindow<T>,"index"> & {
  rankingId?:string;
  reviewSaved?:Probe<T,never>["reviewSaved"];
  retain?(choices:T[]):Choice|void;
};
export type ReviewOrigin = "approved"|"saved"|"fresh";
type Candidate<R> = Omit<Proposal<R>,"approval"> & {
  groupKey?:string;transferId?:string;assessment?:unknown;pin():string;
};

// The cursor is absolute. A persisted page can start after an earlier
// rejection; a retained local source never occupies a provider position.
export type ReviewPolicy<T,A,R,I=never> = {
  checkpoint:Checkpoint; fixed:boolean; limited?:boolean;
  initial?:Reviewed<T>; refill?:{backup?:boolean;attached:boolean;rulesMatch:boolean;locked:boolean};
  discovery:Discovery<A>; position(attempt:A):number;
  local?(attempt:A):Proposal<R>|RejectedRelease|NoMatch|"retry"|undefined;
  read?(cursor:Exclude<Cursor,{kind:"fresh"}>):Reviewed<T> | undefined;
  accept?(choice:T):boolean;
  assess(row:T,attempt:A,origin:ReviewOrigin,window:ReviewWindow<T>):Selection<Candidate<R>|RejectedRelease|NoMatch>;
  search(first:number,distinct?:(member:Member)=>boolean):Promise<Awaited<ReturnType<NonNullable<Probe<T,I>["search"]>>> & {miss?:NoMatch}>;
  coverage?(position:number):Probe<T,I>["coverage"];
} & Required<Pick<Probe<T,I>,"members"|"eligible">>;

export type Replacement = (position:number, observed?:Member[]) => Promise<boolean | {retryInMs:number}>;

type RetryDelay = (error:unknown)=>number|null|undefined;
export function reviewedPage<T,A,R,I=never>(policy:ReviewPolicy<T,A,R,I>, retryDelay?:RetryDelay) {
  const {discovery,search,members,eligible,refill} = policy;
  const restricted = policy.fixed || policy.limited;
  const {history} = policy.checkpoint;
  // New rules may invalidate an untouched ranking, never an unresolved add.
  const invalid = policy.initial && refill && !refill.locked && !refill.rulesMatch;
  if (invalid && refill.attached) throw Error("Mismatched acquisition attachment");
  let queue = !invalid && policy.initial ? copy(policy.initial) : undefined;
  const first = queue?.position ?? (refill && history.recovering ? history.checkpoint?.position : discovery.first);
  const locked = refill?.locked && queue?.position;
  const widen = refill && (refill.backup || (!queue?.first && (refill.attached || history.recovering)));
  const limit = discovery.end ?? Infinity;
  let end = invalid && restricted ? 0 : discovery.end;
  if (queue?.attempts.length && !widen) end = Math.min(limit,queue.first+queue.attempts.length);
  let origin:ReviewOrigin = "saved";
  let local:ReturnType<NonNullable<typeof policy.local>>;
  const resume = ():RankingCursor => invalid && !queue ? {kind:"fresh"} : policy.checkpoint.cursor();

  function copy(page:Reviewed<T>) {
    if (page.attempts.length > remainingPositions(page.first)) throw Error("Invalid reviewed ranking length");
    return {...page,attempts:structuredClone(page.attempts)};
  }

  function bounded(position:number,rows:T[]) {
    return rows.slice(0,Math.min(remainingPositions(position),Math.max(0,limit-position)));
  }

  function ranked(cursor:Exclude<Cursor,{kind:"fresh"}>) {
    // A committed refill can start immediately after the rejected choice.
    if (cursor.kind === "advance" && queue?.first === cursor.position) return queue;
    const stored = policy.read?.(cursor);
    if (!stored && cursor.kind === "advance" && queue) return queue;
    const page = stored ? copy(stored) : queue;
    const {choice} = cursor;
    if (!page || page.position !== choice.position || page.rankingId !== choice.rankingId ||
        page.attempts[choice.position-page.first] === undefined)
      throw Error("Mismatched selection checkpoint");
    return page;
  }

  return {
    discovery:{...discovery,first,resume,get end(){return end;},
      async prepare(attempt:A,cursor:Cursor) {
        local = policy.local?.(attempt);
        if (local) return;
        const position = policy.position(attempt);
        if (cursor.kind !== "fresh" && position === cursor.position) {
          queue = ranked(cursor);
          if (cursor.kind === "advance") {
            const index = position-queue.first;
            const accept = policy.accept ?? eligible;
            const attempts = queue.attempts.filter((row,i) => i < index || (!restricted && accept(row)));
            queue = {...queue,position,attempts};
          }
        }
        origin = cursor.kind === "resume" || locked === position ? "approved" : "saved";
        if (queue && queue.attempts[position-queue.first] !== undefined) return;
        if (origin === "approved") throw Error("Mismatched selection checkpoint");
        const {choices,miss,retain} = await search(position);
        const attempts = bounded(position,choices);
        queue = copy({first:position,position,attempts});
        if (refill || policy.initial) end = position+attempts.length;
        if (attempts.length) retain?.(attempts);
        origin = "fresh";
        local = miss;
      },
    },
    async select(attempt:A,cursor:Cursor):Selection<Proposal<R>|RejectedRelease|NoMatch> {
      if (local) return local;
      if (!queue?.attempts.length) return new NoMatch("No eligible release");
      const position = policy.position(attempt);
      const {first,attempts,rankingId} = queue;
      const index = position-first;
      const window = {first,position,index,attempts:structuredClone(attempts)};
      const current = window.attempts[index];
      if (current === undefined || (cursor.kind === "resume" &&
          (position !== cursor.position || cursor.choice.rankingId !== rankingId)))
        throw Error("Mismatched selection checkpoint");
      if (origin === "approved" && !rankingId) throw Error("Missing approved ranking");
      const candidate = await policy.assess(current,attempt,origin,window);
      if (typeof candidate === "string" || candidate instanceof RejectedRelease || candidate instanceof NoMatch) return candidate;
      const {release,parts,groupKey,transferId,assessment,pin} = candidate;
      const checkpoint = policy.checkpoint;
      if (cursor.kind === "resume") {
        const selected = cursor.choice;
        if (selected.key !== (groupKey ?? parts[0]?.key) || selected.transferId !== transferId ||
            history.find(selected.key)) throw Error("Mismatched selection checkpoint");
      }
      if (origin === "approved") return {release,parts,approval:{existing:rankingId!,groupKey}};
      return {release,parts,approval:{checkpoint,position,groupKey,transferId,assessment,pin() {
        const id = pin();
        queue = {first,position,attempts,rankingId:id};
        return id;
      }}};
    },
    async canReplace(position:number,observed:Member[] = []) {
      if (restricted || !remainingPositions(position+1)) return false;
      const cursor = resume();
      if (cursor.kind !== "resume" || cursor.position !== position) return false;
      const {choice} = cursor;
      const saved = ranked(cursor);
      const index = position-saved.first;
      const remaining = saved.attempts.slice(index+1);
      let commit:(()=>Choice|void)|undefined;
      const result = await replacementAvailable<T,I>({
        position,allowed:true,members,eligible,search:(distinct,first)=>search(first,distinct),reviewSaved:saved.reviewSaved,
        end:discovery.end,coverage:policy.coverage?.(position),
        current:[...members(saved.attempts[index]!),...observed],remaining,
        stage(rows,write) {
          if (rows.length === remaining.length && rows.every((row,i)=>row === remaining[i])) return;
          const next = position+1;
          const tail = structuredClone(bounded(next,rows));
          commit = () => {
            // A receipt replaces the persisted ranking. Inline writers instead
            // keep the prefix; a fresh provider page owns a new offset.
            const receipt = saved.retain?.(structuredClone(tail));
            if (receipt) return receipt;
            write?.(structuredClone(tail));
            queue = write ? {first:next,position:next,attempts:tail}
              : {...saved,attempts:[...saved.attempts.slice(0,index+1),...tail]};
            end = next+tail.length;
          };
        },
      }).catch((error:unknown) => {
        // A provider outage isn't evidence against the attached transfer.
        const delay = retryDelay?.(error);
        if (delay === undefined) throw error;
        return delay === null ? false : {retryInMs:delay};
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
type Inspection = {intent:"inspect";source:unknown;ports:Scope & Import<unknown,unknown,unknown>};
type Inventory = Publisher<unknown,"done"|undefined> & {
  checkpoints?:Page["checkpoints"];
  stagedVersion?():Promise<unknown>;
  reusableVersions?():Iterable<unknown>;
};
export type AcquisitionPlan = Inspection |
  {intent:"offers"; inventory?:Inventory; terminal?:Terminal; page?:Page};

export function resume<S,I,V>(source:S,ports:Scope & Import<S,I,V>,terminal?:Terminal):Inspection {
  return {intent:"inspect",source,ports:{...ports,delegated:!!terminal,settle:settlement(terminal)}};
}

export function prepared<A,R,D,S,I,V>(page:AcquisitionPage<A,R,D,S,I,V>) {
  return {intent:"offers" as const,inventory:page,terminal:page.terminal,page};
}

// A stored ranking, an in-flight client add, and the files on disk are
// independent evidence. Only the engine turns them into the next attempt.
export type AcquisitionFacts<T,A,R,D,S,I,V,C=never> = {
  items: Scope["items"];
  assertActive():void;
  admission: Admission;
  transaction: RejectionPolicy["transaction"];
  retryDelay: RetryDelay;
  review: ReviewPolicy<T,A,R,C>;
  effects: RejectionEffects;
  checkpoints: Omit<Checkpoints<A,R,D,S>,"history">;
  transfer: {
    attach: AcquisitionPage<A,R,D,S,I,V>["attach"];
    download(attachment:D, replace:Replacement):Outcome<{ready:readonly S[]; park?:()=>never}>;
  };
  files: Import<S,I,V>;
  inventory?: Inventory;
  terminal?: Terminal;
  failed?(error:unknown):Promise<void>;
  fallback?: AlternativesAfterMiss<A,R>;
};

export function acquire<T,A,R,D,S,I,V,C=never>(facts:AcquisitionFacts<T,A,R,D,S,I,V,C>):AcquisitionPlan {
  const {review, effects, items, assertActive, terminal, admission, transaction, transfer} = facts;
  const {history} = review.checkpoint;
  const {discovery,select,canReplace} = reviewedPage(review,facts.retryDelay);
  const {inspection,transfer:attachment} = facts.checkpoints;
  // Some stores keep the attachment as the identity proof for an inspection.
  // Only a matching source can supersede observation.
  if (inspection && attachment && (inspection.key !== attachment.key ||
      inspection.position !== attachment.position || inspection.infoHash.toLowerCase() !== attachment.infoHash.toLowerCase()))
    throw Error("Conflicting acquisition checkpoints");
  const plan = prepared<A,R,D,S,I,V>({
    items,assertActive,terminal,admission,discovery,select,...facts.files,
    fallback:facts.fallback,failed:facts.failed,attach:transfer.attach,
    download:attachment=>transfer.download(attachment,canReplace),
    checkpoints:{
      ...facts.checkpoints,
      transfer:inspection ? undefined : attachment,
      history:{
        find:(key,hash)=>history.find(key,hash),
        // A pending add may be a later member of an approved group.
        assertSelection:(position,key)=>history.assertSelection(position,effects.groupKey ?? key),
      },
    },
    recovery:{
      transaction,substitution:review.fixed ? "fixed" : "allowed",
      clearAbsentRegistration:effects.clearAbsentRegistration,
      record:(failure,action)=>recordRejection(history,effects,failure,action),
    },
  });
  return facts.inventory ? {...plan,inventory:{...facts.inventory,checkpoints:plan.page.checkpoints}} : plan;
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
  const {page} = plan;
  if (!page) return settle("exhausted");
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
  return settle("exhausted",outcome instanceof NoMatch ? outcome.reason : undefined);
}

async function* candidates(adapter:Page,receipts:ReturnType<typeof checkpoint>): Program<"done"|"exhausted"|NoMatch> {
  checkScope(adapter);
  const substitution = adapter.recovery?.substitution ?? "allowed";
  const {checkpoints} = adapter;
  const {registration,transfer,inspection,saved} = receipts;
  const location = saved?.position;
  const pinned = typeof location === "number" ? location : undefined;
  let end = adapter.discovery.end;
  const queue = searchWindow(adapter.discovery,substitution,pinned);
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
    // Local sources don't consume provider positions. Resize only the unused ranked tail.
    if (adapter.discovery.end !== end) {
      end = adapter.discovery.end;
      const used = queue.slice(0,position).filter(row => row.position !== null).length;
      const local = queue.slice(position).filter(row => row.position === null);
      const ranked = searchWindow({...adapter.discovery,retained:[]},substitution,pinned);
      queue.splice(position,Infinity,...local,...ranked.slice(used));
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
