import { resolveReleaseIndexes } from "./rules";
import type { FileRecord, Listing, Inspection as Assessment } from "./item";
import { itemKey, itemScope, type ItemPolicy, type ItemScope, type PolicyEvidence, type LibraryItemRef } from "./item";
import { remainingPositions, searchWindow, type CandidateHistory, type RankingCursor, type Discovery } from "./choices";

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
export type Evidence<F extends (...args: never[]) => unknown> = Exclude<Awaited<ReturnType<F>>, string | RejectedRelease>;

export type RecoveryAction = "next" | "stop";
export type RejectionPolicy = {
  transaction(decide: () => "done" | "retry"): "done" | "retry";
  substitution: "fixed" | "allowed";
  clearAbsentRegistration?(): void;
  record(rejection: RejectedRelease, action: RecoveryAction): RecoveryAction;
  finish?(failure:RejectedRelease,action:RecoveryAction):void;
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
};

export async function recover(scope: Scope, rejection: RejectedRelease): Promise<"done" | "retry"> {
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
    if (!policy.finish) return committed === "next" ? "retry" : "done";
    policy.finish(rejection,committed);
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

// Each ready source is one independently inspectable inventory. A pack can
// supply many items; several transfers can also supply just one inventory.
type Downloads<D,S,I,V> = Import<S,I,V> & {
  download(attachment:D): Outcome<{ready:readonly S[]; park?:()=>never}>;
};

type Registration<R,D,S,I,V> = Scope & { attach(release:R, settlement?:RegistrationProof):Outcome<D> } & Downloads<D,S,I,V>;

type Source = { key: string; infoHash: string };
export type RegistrationProof = Source & {proof:"bound"|"absent"; stopped?:boolean};
type Pending = Source & {
  // Some stores must bind an interrupted member before the group can
  // continue. Others return the reconciliation with the attachment.
  reconcile?():Promise<RegistrationProof>;
};
type Eligibility = {
  isBlocked(source: Source): boolean;
  history?: Pick<CandidateHistory,"find" | "assertSelection">;
};

// Checkpoints are evidence of effects, not instructions from the family.
// The position belongs to the whole release. A retained source never uses
// a search position, and can disappear from discovery while being inspected.
type Located<A,T> = Source & { position: number; read(attempt: A): T | Promise<T> };
type Inspected<A,S> = Source & {
  position: number | { retained(attempt: A): boolean };
  validate?(): void;
} & ({read(): S | Promise<S>} | {inventory():readonly S[]});
export type Checkpoints<A,R,D,S> = Eligibility & {
  registration?: Located<A,R> & Pending | null;
  transfer?: Located<A,D> | null;
  inspection?: Inspected<A,S> | null;
};

export type Alternatives<A> = {
  cursor: Exclude<RankingCursor,{kind:"stop"}>;
  insertRetained(...attempts: A[]): void;
};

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
function approve<R>(scope: Scope & {admission:Admission}, proposal:Proposal<R>, cursor:Alternatives<unknown>["cursor"]) {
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

export type AcquisitionPage<A, R, D, S, I, V> = Registration<R, D, S, I, V> & {
  admission: Admission;
  discovery: Discovery<A>;
  select(attempt: A, alternatives: Alternatives<A>): Selection<Proposal<R> | RejectedRelease>;
  exhausted?(): Promise<"done">;
  failed?(error:unknown):Promise<void>;
  checkpoints?: Checkpoints<A,R,D,S>;
};

function checkScope(scope: Scope) {
  const keys = new Set(scope.items.map(item => typeof item === "string" ? item : itemKey(item)));
  if (!keys.size || keys.size !== scope.items.length) throw new Error("Expected distinct acquisition items");
  scope.assertActive();
}

// The entry point names the earliest uncommitted effect. A child writer
// gets no selector, and an import cannot get back to the torrent client.
type Resume<S,D> = Source & ({attachment:D} | ({read():S | Promise<S>} | {inventory():readonly S[]}) & {validate?():void});
type Entry<R,D,S,I,V> =
  | {stage:"register"; ports:Registration<R,D,S,I,V>; release:R; pending?:Pending}
  | {stage:"resume"; ports:Scope & Downloads<D,S,I,V>; saved:Resume<S,D>; eligibility:Eligibility}
  | {stage:"inspect"; ports:Scope & Import<S,I,V>; source:S};

type Stage = Entry<never,never,never,never,never>["stage"] | "observe" | "select" | "claim" | "publish";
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

export function advance<R,D,S,I,V>(entry:Entry<R,D,S,I,V>) {
  return drive(execute<R,D,S,I,V>(entry));
}

async function* execute<R,D,S,I,V>(entry:Entry<R,D,S,I,V>): Program<"done" | "retry"> {
  const {ports} = entry;
  checkScope(ports);
  let batch: {ready:readonly S[];park?:()=>never};
  if (entry.stage === "inspect") batch = {ready:[entry.source]};
  else {
    yield entry.stage;
    ports.assertActive();
    let attachment:D;
    if (entry.stage === "register") {
      const {pending} = entry;
      const settled = await pending?.reconcile?.();
      if (pending?.reconcile) {
        if (!settled || settled.key !== pending.key || settled.infoHash.toLowerCase() !== pending.infoHash.toLowerCase() ||
            (settled.proof !== "absent" && settled.proof !== "bound"))
          throw Error("Cannot reconcile pending registration");
        ports.assertActive();
      }
      const result = await entry.ports.attach(entry.release,settled);
      if (result === "done") return "done";
      if (result instanceof RejectedRelease) {
        if (pending && !settled && (!(result instanceof ReconciledRejection) || result.key !== pending.key ||
            result.hash?.toLowerCase() !== pending.infoHash.toLowerCase()))
          throw new Error("Cannot reconcile pending registration");
        return recover(ports,result);
      }
      attachment = result;
    } else {
      const {saved,eligibility} = entry;
      const {key,infoHash} = saved;
      if (!("attachment" in saved)) saved.validate?.();
      const previous = eligibility.history?.find(key,infoHash);
      if (previous) return recover(ports,previous);
      if (eligibility.isBlocked({key,infoHash})) return recover(ports,new RejectedRelease("blocked",key,infoHash));
      if (!("attachment" in saved))
        return yield* inspectBatch(ports,{ready:"inventory" in saved ? saved.inventory() : [await saved.read()]});
      attachment = saved.attachment;
    }
    yield "observe";
    ports.assertActive();
    const result = await entry.ports.download(attachment);
    if (result instanceof RejectedRelease) return recover(ports,result);
    if (result === "done") return result;
    batch = result;
  }
  return yield* inspectBatch(ports,batch);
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

export function acquire<A,R,D,S,I,V>(adapter: AcquisitionPage<A,R,D,S,I,V>) {
  return drive(fulfill(prepared(adapter)));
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
type Inspection = Extract<Entry<never,never,unknown,unknown,unknown>,{stage:"inspect"}>;
type Receipt<T> = { intent:"verify"; publisher:Publisher<unknown,T>; version:unknown };
type Inventory = Publisher<unknown,"done"|undefined> & {
  checkpoints?:Page["checkpoints"];
  stagedVersion?():Promise<unknown>;
  reusableVersions?():Iterable<unknown>;
};
export type AcquisitionPlan<T> = Receipt<T> | ((
  {intent:"offers"; inventory?: Inventory; ranking():Promise<Ranking|null>} |
  (Inspection & {intent:"inspect"})) & {finish?():T}
);

export function resume<S,I,V>(entry:Extract<Entry<never,never,S,I,V>,{stage:"inspect"}>) {
  return {intent:"inspect" as const,...entry};
}

export function resumePublication<V,T>(publisher:Publisher<V,T>, version:V):Receipt<T> {
  return {intent:"verify",publisher,version};
}

export function prepared<A,R,D,S,I,V,T = "done">(page:AcquisitionPage<A,R,D,S,I,V>,finish?:()=>T,
  refill?:(first:number)=>Promise<AcquisitionPage<A,R,D,S,I,V>|null>) {
  return {intent:"offers" as const,inventory:page,ranking:async () => ({page,refill}),finish};
}

function checkpoint<A,R,D,S>(receipts?:Checkpoints<A,R,D,S>) {
  const {registration,transfer,inspection} = receipts ?? {};
  if ([registration,transfer,inspection].filter(Boolean).length > 1) throw Error("Conflicting acquisition checkpoints");
  return {registration,transfer,inspection,saved:registration ?? transfer ?? inspection};
}

async function* ranked({page,refill}:Ranking):Program<void> {
  let remaining = refill;
  for (;;) {
    try {
      if ((yield* candidates(page)) !== "exhausted") break;
    } catch (error) {
      if (error instanceof AcquisitionSuspended || !page.failed) throw error;
      await page.failed(error);
      break;
    }
    // Only a rejected saved ranking can spend the remaining positions.
    // A fresh search, fixed choice or interrupted turn cannot recurse.
    if (remaining && page.recovery?.substitution === "allowed") {
      const {first = 0,end} = page.discovery;
      if (end === undefined || end <= first || end-first > remainingPositions(first))
        throw Error("Invalid reviewed ranking length");
      page.assertActive();
      const next = remainingPositions(end) ? await remaining(end) : null;
      if (next) {
        if (next.discovery.first !== end) throw Error("Replacement ranking changed search position");
        page = next;
        remaining = undefined;
        continue;
      }
    }
    await page.exhausted?.();
    break;
  }
}

export async function* fulfill<T>(input:AcquisitionPlan<T> | (()=>Promise<AcquisitionPlan<T>|null>)):Program<T|"done"> {
  const plan = typeof input === "function" ? await input() : input;
  if (!plan) return "done";
  if (plan.intent === "verify") return yield* publish(plan.publisher,plan.version);
  if (plan.intent === "inspect") {
    if ((yield* execute(plan)) === "retry") throw new Error("A delegated writer cannot select a replacement");
  } else {
    const {inventory} = plan;
    if (inventory) {
      checkScope(inventory);
      const {registration,saved} = checkpoint(inventory.checkpoints);
      const staged = await inventory.stagedVersion?.();
      inventory.assertActive();
      if (staged !== undefined) {
        if (registration) throw Error("Publication conflicts with a pending registration");
        yield* publish(inventory,staged);
        return plan.finish ? plan.finish() : "done";
      }
      const local = saved ? undefined : inventory.reusableVersions?.();
      for (const version of local ?? []) {
        if ((yield* publish(inventory,version)) === "done") return plan.finish ? plan.finish() : "done";
      }
      inventory.assertActive();
    }
    const ranking = await plan.ranking();
    if (ranking) yield* ranked(ranking);
  }
  return plan.finish ? plan.finish() : "done";
}

async function* candidates<A,R,D,S,I,V>(adapter:AcquisitionPage<A,R,D,S,I,V>): Program<"done"|"exhausted"> {
  checkScope(adapter);
  const substitution = adapter.recovery?.substitution ?? "allowed";
  const {checkpoints} = adapter;
  const {registration,transfer,inspection,saved} = checkpoint(checkpoints);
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
    // An add without a reply must reconcile at the client, even if the
    // release has since been blocked. Only a settled add can be replaced.
    let outcome: "done" | "retry";
    if (registration) {
      outcome = yield* execute({stage:"register",ports:adapter,release:await registration.read(attempts[0]!),pending:registration});
    } else if (transfer) {
      const attachment = await transfer.read(attempts[0]!);
      outcome = yield* execute({stage:"resume",ports:adapter,eligibility:checkpoints,saved:{key:transfer.key,infoHash:transfer.infoHash,attachment}});
    } else if (inspection) {
      outcome = yield* execute({stage:"resume",ports:adapter,eligibility:checkpoints,saved:inspection});
    } else {
      throw new Error("Missing acquisition checkpoint");
    }
    if (outcome === "done") return "done";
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
    const selected = await adapter.select(entry.attempt, {
      cursor,
      insertRetained: (...entries) => { queue.splice(position + 1, 0, ...entries.map(attempt => ({position:null,attempt}))); },
    });
    if (selected === "done") return "done";
    if (selected === "retry") continue;
    const release = selected instanceof RejectedRelease ? selected : approve(adapter,selected,cursor);
    if (release instanceof RejectedRelease) {
      if (await recover(adapter,release) === "done") return "done";
      continue;
    }
    if ((yield* execute({stage:"register",ports:adapter,release})) === "done") return "done";
  }
  adapter.assertActive();
  return "exhausted";
}
