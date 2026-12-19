import { itemKey, type LibraryItemRef } from "./item";
import { reviewSequence, searchWindow, type CandidateHistory, type RankingCursor, type Discovery } from "./choices";
import type { recoveryReservation } from "./parts";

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
type Reservation = ReturnType<typeof recoveryReservation>;
type RecoveryRoute = {
  coordinator?(rejection:RejectedRelease): Reservation | undefined;
  continuation?: never;
} | {
  // A part can report failure but cannot advance the selection itself.
  coordinator?: never;
  continuation: {
    writer:number;
    owner(): {
      reservation:Reservation;
      ranking?:string;
      bind(previous:number,next:number):void;
    } | undefined;
    enqueue(rejection:RejectedRelease,ranking?:string):number;
    finish(action:RecoveryAction,ranking?:string):void;
  };
};

export type RejectionPolicy = {
  transaction(decide: () => "done" | "retry"): "done" | "retry";
  substitution: "fixed" | "allowed";
  clearAbsentRegistration?(): void;
  record(rejection: RejectedRelease, action: RecoveryAction): RecoveryAction;
} & RecoveryRoute;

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
    const permission = policy.substitution === "allowed" ? "next" : "stop";
    const continuation = policy.continuation;
    const group = continuation?.owner();
    const reservation = group?.reservation ?? policy.coordinator?.(rejection);
    const action = reservation?.claim(continuation ? "child" : "parent",permission) ?? permission;
    const committed = policy.record(rejection,action);
    if (committed === "next" && action !== "next") throw new Error("Unauthorized acquisition replacement");
    // Once the client proves absence, consume the pending add with the
    // rejection. A restart must not treat it as another instruction to add.
    if (rejection instanceof ReconciledRejection && rejection.reconciliation === "absent")
      policy.clearAbsentRegistration?.();
    if (!continuation) return committed === "next" ? "retry" : "done";
    if (committed !== action) throw new Error("Inconsistent part recovery");
    if (action === "next") {
      const next = continuation.enqueue(rejection,group?.ranking);
      if (!Number.isSafeInteger(next) || next <= continuation.writer) throw new Error("Invalid recovery successor");
      group?.bind(continuation.writer,next);
    }
    continuation.finish(action,group?.ranking);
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

type Transfer<D, S, I, V> = {
  download(attachment: D): Outcome<S>;
} & Import<S, I, V>;

type Output<S,I,V> = {source:S; stages:Import<S,I,V>};
type Downloads<D,S,I,V> = Transfer<D,S,I,V> | {
  downloadParts(attachment:D):Outcome<readonly Output<S,I,V>[] | {ready:readonly Output<S,I,V>[]; park():never}>;
};

type Registration<R,D,S,I,V> = Scope & { attach(release:R):Outcome<D> } & Downloads<D,S,I,V>;

type Source = { key: string; infoHash: string };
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
  read(): S | Promise<S>;
};
export type Checkpoints<A,R,D,S> = Eligibility & {
  registration?: Located<A,R> | null;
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

export type MediaAdapter<A, R, D, S, I, V> = Registration<R, D, S, I, V> & {
  admission: Admission;
  discovery: Discovery<A>;
  select(attempt: A, alternatives: Alternatives<A>): Selection<Proposal<R> | RejectedRelease>;
  exhausted?(): Promise<"done">;
  checkpoints?: Checkpoints<A,R,D,S>;
};

function checkScope(scope: Scope) {
  const keys = new Set(scope.items.map(item => typeof item === "string" ? item : itemKey(item)));
  if (!keys.size || keys.size !== scope.items.length) throw new Error("Expected distinct acquisition items");
  scope.assertActive();
}

// The entry point names the earliest uncommitted effect. A child writer
// gets no selector, and an import cannot get back to the torrent client.
type Resume<S,D> = Source & ({attachment:D} | {read():S | Promise<S>; validate?():void});
type Phase<R,D,S,I,V> =
  | {stage:"register"; ports:Registration<R,D,S,I,V>; release:R; pending?:Source}
  | {stage:"resume"; ports:Scope & Downloads<D,S,I,V>; saved:Resume<S,D>; eligibility:Eligibility}
  | {stage:"observe"; ports:Scope & Downloads<D,S,I,V>; attachment:D}
  | {stage:"inspect"; ports:Scope & Import<S,I,V>; source:S}
  | {stage:"claim"; ports:Scope & Import<S,I,V>; evidence:I; reviewInvalid?:boolean};

// Callers may start a transfer or resume durable work, never promote an
// arbitrary version. Claim and publication are engine-internal transitions.
type Entry<R,D,S,I,V> = Exclude<Phase<R,D,S,I,V>,{stage:"claim"|"observe"}>;

type Stage = Phase<never,never,never,never,never>["stage"] | "select" | "publish";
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

export function resume<D,S,I,V>(entry:Exclude<Entry<never,D,S,I,V>,{stage:"register"}>) {
  return { [unit]: async function* (): Program {
    if ((yield* execute<never,D,S,I,V>(entry)) === "retry")
      throw new Error("A delegated writer cannot select a replacement");
    return "done";
  }};
}

export function advance<R,D,S,I,V>(entry:Entry<R,D,S,I,V>) {
  return drive(execute<R,D,S,I,V>(entry));
}

async function* execute<R,D,S,I,V>(entry:Phase<R,D,S,I,V>): Program<"done" | "retry"> {
  checkScope(entry.ports);
  let phase = entry;
  for (;;) {
    yield phase.stage;
    phase.ports.assertActive();
    switch (phase.stage) {
      case "register": {
        const {ports,release,pending} = phase;
        const attachment = await ports.attach(release);
        if (attachment === "done") return "done";
        if (attachment instanceof RejectedRelease) {
          if (pending && (!(attachment instanceof ReconciledRejection) || attachment.key !== pending.key ||
              attachment.hash?.toLowerCase() !== pending.infoHash.toLowerCase()))
            throw new Error("Cannot reconcile pending registration");
          return recover(ports,attachment);
        }
        phase = {stage:"observe",ports,attachment};
        break;
      }
      case "resume": {
        const {ports,saved,eligibility} = phase;
        const {key,infoHash} = saved;
        if ("read" in saved) saved.validate?.();
        const previous = eligibility.history?.find(key,infoHash);
        if (previous) return recover(ports,previous);
        if (eligibility.isBlocked({key,infoHash}))
          return recover(ports,new RejectedRelease("blocked",key,infoHash));
        if ("attachment" in saved) phase = {stage:"observe",ports,attachment:saved.attachment};
        else {
          if (!("inspect" in ports)) throw new Error("Missing part receipts");
          phase = {stage:"inspect",ports,source:await saved.read()};
        }
        break;
      }
      case "observe": {
        const {ports,attachment} = phase;
        if ("downloadParts" in ports) {
          const outputs = await ports.downloadParts(attachment);
          if (outputs instanceof RejectedRelease) return recover(ports,outputs);
          if (outputs === "done") return "done";
          const ready = "ready" in outputs ? outputs.ready : outputs;
          if (!ready.length) throw new Error("No acquisition outputs");
          // A part can reject the entire choice, never advance its own ranking.
          for (const {source,stages} of ready) {
            let failed = false;
            const recovery = ports.recovery;
            const child = {...stages,items:ports.items,assertActive:ports.assertActive,
              recovery: recovery && {...recovery,record(r:RejectedRelease,a:RecoveryAction) {
                failed = true;
                return recovery.record(r,a);
              }}};
            const next = yield* execute<never,never,S,I,V>({stage:"inspect",source,ports:child});
            if (failed) return next;
          }
          if ("ready" in outputs) return outputs.park();
          return "done";
        }
        const source = await ports.download(attachment);
        if (source instanceof RejectedRelease) return recover(ports,source);
        if (source === "done") return "done";
        phase = {stage:"inspect",ports,source};
        break;
      }
      case "inspect": {
        const {ports,source} = phase;
        const evidence = await ports.inspect(source);
        if (evidence instanceof RejectedRelease) return recover(ports,evidence);
        if (evidence === "done") return "done";
        const review = ports.fileReview;
        const policy = review ? review.policy(evidence) : undefined;
        if (review && policy && policy.initial !== "none") {
          ports.assertActive();
          const selected = await review.select(evidence);
          if (selected instanceof RejectedRelease) return recover(ports,selected);
          if (selected !== null) {
            phase = {stage:"claim",ports,evidence:selected};
            break;
          }
          if (policy.initial === "required") throw new Error("Missing required file selection");
        }
        phase = {stage:"claim",ports,evidence,reviewInvalid:policy?.onInvalid};
        break;
      }
      case "claim": {
        const {ports,evidence} = phase;
        const version = await ports.claim(evidence);
        // Only an unreviewed inventory can be reconsidered. A concrete
        // selection never silently falls back to a different set of files.
        if (version instanceof RejectedRelease && version.reason === "invalid-files" &&
            phase.reviewInvalid && ports.fileReview) {
          yield "inspect";
          ports.assertActive();
          const selected = await ports.fileReview.select(evidence,version);
          if (selected instanceof RejectedRelease) return recover(ports,selected);
          if (selected === null) return recover(ports,version);
          phase = {stage:"claim",ports,evidence:selected};
          break;
        }
        if (version instanceof RejectedRelease) return recover(ports,version);
        if (version === "done") return "done";
        return yield* publish(ports,version);
      }
    }
  }
}

export function acquire<A,R,D,S,I,V>(adapter: MediaAdapter<A,R,D,S,I,V>) {
  return drive(fulfill(async () => prepared(adapter)));
}

// Only the engine constructs executable units. Independent units can run in
// parallel, while a release covering many items still has one ordered writer.
const unit = Symbol("unit");
export type Unit<T> = { [unit](): Program<T> };

type Publisher<V,T> = Scope & { publish(version:V): Promise<T> };

async function* publish<V,T>(ports:Publisher<V,T>, version:V): Program<T> {
  yield "publish";
  checkScope(ports);
  return ports.publish(version);
}

// A durable receipt can resume publication, but cannot restart discovery.
export function resumePublication<V,T>(ports:Publisher<V,T>, version:V): Unit<T> {
  return { [unit]: () => publish(ports,version) };
}

// A local version may lose review (quality, withdrawn demand, or missing
// files). Only exhaust local holdings before fetching a new ranking.
async function* localVersions<V,T>(ports:Publisher<V,T | undefined>, versions:Iterable<V>): Program<T | undefined> {
  for (const version of versions) {
    const outcome = yield* publish(ports,version);
    if (outcome !== undefined) return outcome;
  }
}

type Input<T> = Unit<T> | { result:T };

export function preferLocal<V,T>(ports:Publisher<V,T | undefined>, versions:Iterable<V>,
  discover:() => Promise<Input<T>>):Unit<T> {
  return { [unit]: async function* () {
    const local = yield* localVersions(ports,versions);
    if (local !== undefined) return local;
    ports.assertActive();
    const next = await discover();
    return "result" in next ? next.result : yield* next[unit]();
  }};
}

export function prepared<A,R,D,S,I,V,T = never>(adapter: MediaAdapter<A,R,D,S,I,V>, finish?: () => T): Unit<T | "done"> {
  return { [unit]: async function* () {
    yield* candidates(adapter);
    return finish ? finish() : "done" as const;
  }};
}

type Review<R> = { ranking: R | undefined; backup: boolean; position: number };

export function rankedUnit<R,T,A,L,D,S,I,V>(input: Parameters<typeof reviewSequence<R>>[0], result:T,
  review:(batch: Review<R>) => Promise<{
      selection: MediaAdapter<A,L,D,S,I,V> & { discovery: {end:number} };
      failed(error:unknown):Promise<void>;
      eligible():boolean;
    } | null>): Unit<T> {
  return { [unit]: async function* () {
    for (const batch of reviewSequence(input)) {
      const page = await review(batch);
      if (!page) break;
      try {
        if ((yield* candidates(page.selection)) !== "exhausted") break;
      } catch (error) {
        if (error instanceof AcquisitionSuspended) throw error;
        await page.failed(error);
        break;
      }
      if (!page.eligible()) break;
      batch.rejected(page.selection.discovery.end - batch.position);
    }
    return result;
  }};
}

export function mapResult<T,U>(input:Input<T>, finish:(result:T)=>U):Unit<U> {
  return { [unit]: async function* () {
    return finish("result" in input ? input.result : yield* input[unit]());
  }};
}

export async function* fulfill<T,U = never,V = never,E = never>(
  load: () => Promise<Unit<T> | {result:U} | null>,
  complete?: () => V, failed?: (error:unknown) => E,
): Program<T | U | V | E | "done"> {
  try {
    const input = await load();
    if (!input) return complete ? complete() : "done";
    if ("result" in input) return input.result;
    const result = yield* input[unit]();
    return complete ? complete() : result;
  } catch (error) {
    if (failed) return failed(error);
    throw error;
  }
}

async function* candidates<A,R,D,S,I,V>(adapter:MediaAdapter<A,R,D,S,I,V>): Program<"done"|"exhausted"> {
  checkScope(adapter);
  const substitution = adapter.recovery?.substitution ?? "allowed";
  const {checkpoints} = adapter;
  const {registration,transfer,inspection} = checkpoints ?? {};
  if ([registration,transfer,inspection].filter(Boolean).length > 1)
    throw new Error("Conflicting acquisition checkpoints");
  const saved = registration ?? transfer ?? inspection;
  if ("publish" in adapter) {
    const staged = await adapter.stagedVersion?.();
    adapter.assertActive();
    if (staged !== undefined) {
      if (registration) throw new Error("Publication conflicts with a pending registration");
      yield* publish(adapter,staged);
      return "done";
    }
    if (!saved && adapter.reusableVersions) {
      const outcome = yield* localVersions(adapter,adapter.reusableVersions());
      if (outcome !== undefined) return outcome;
    }
  }
  const location = saved?.position;
  const pinned = typeof location === "number" ? location : undefined;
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
  for (let position = start; position < queue.length; position++) {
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
  await adapter.exhausted?.();
  return "exhausted";
}
