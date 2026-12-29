import { beginRetirementPass, type RetirementGroup } from "@podible/engine/retirement";
import type { RetirementStore } from "@podible/lifecycle/retirement";
import type { RegistrationRef } from "@podible/lifecycle/registration";
import type { Transfer } from "@podible/application/item-command";
import type { Binding } from "./torrent-stewardship";
import type { TorrentRetirement, RetirementLocator } from "./torrent-retirement";
import type { TestRequests, TestRequest } from "./test-requests";
import type { daemonRemovalProof } from "./torrent-retirement-transmission";
import { withRegistrationLock } from "./torrent-use";

type Operation = Parameters<TorrentRetirement["execute"]>[2];
type Nomination = Omit<Operation,"operationId"> | {workId:string;transfer:Transfer;due?:number};
type Wake = {workId:string;id:string};
type Batch = {source:"books"|"screen";offset:number};
export type ItemRetirement = Pick<RetirementStore, "workFamily" | "reviews"> & {
  active(): void;
  busy(ref: RegistrationRef): boolean;
  available(): boolean;
  sealed?: {
    registered(family: string): boolean;
    unfinished: RetirementStore["unfinished"];
    retire(workId: string, transfer: Transfer, operationId: string): ReturnType<Parameters<typeof beginRetirementPass>[0][number]["run"]>;
  };
};

type Managed = {
  clientId: string;
  find(locator: RetirementLocator): Binding | null;
  eligible(binding: Binding, now: number): boolean;
  retire(operation: Operation): ReturnType<TorrentRetirement["execute"]>;
};
type Sweep = {
  log(message: string): void;
  page(): ReturnType<RetirementStore["page"]>;
  saveCursor(workId: string): void;
  tests: Pick<TestRequests, "pending" | "inventory" | "release" | "finish"> & {
    withdraw(test: TestRequest, registrations: TestRequest["registrations"]): void;
    transaction(effect: () => void): void;
  };
  candidates?: {
    pending: TorrentRetirement["pending"];
    retired(ref: RegistrationRef): boolean;
    seedFloor(binding: Binding): number;
    observe(binding: Binding): Promise<ReturnType<typeof daemonRemovalProof>>;
    replacement(): (RetirementLocator & { replacement:string }) | undefined | null;
    bindings(batch: Batch): Binding[];
  };
};
export type RetirementPass = ItemRetirement & {
  now(): number;
  reserve(key: string): string | null;
  managed?: Managed;
};

function inventory(ctx:ItemRetirement, pass?:RetirementPass, wake?:Wake, sweep?:Sweep, batch?:Batch) {
  const { active, sealed } = ctx;
  const managed = pass?.managed;
  const candidates = sweep?.candidates;
  const deferred = (message:string) => () => {
    active();
    sweep?.log("[stewardship] "+message);
  };
  function review(operation:Nomination,key:string,prior?:string) {
    const {clientId,nativeId} = "transfer" in operation ? operation.transfer :
      {clientId:operation.clientId,nativeId:operation.infoHash};
    const ref = {clientId,infoHash:nativeId};
    return {
      clientId,nativeId,due:"transfer" in operation ? operation.due : undefined,
      busy:() => ctx.busy(ref),
      deferred:wake ? undefined : deferred("Record retirement deferred; existing claims remain protected."),
      run:() => withRegistrationLock(ref,async () => {
        active();
        const operationId = prior ?? ("transfer" in operation && wake ? wake.id : pass?.reserve(key));
        if (!operationId) return {status:"blocked" as const};
        if ("transfer" in operation) {
          if (!sealed) throw Error("Missing registration client");
          return sealed.retire(operation.workId,operation.transfer,operationId);
        }
        if (!managed) throw Error("Missing maintenance ownership");
        return managed.retire({...operation,operationId});
      }),
    };
  }
  const pending = [];
  if (candidates) for (const {operationId,source,clientId,infoHash,testItem,replacement,withdrawnWork,packNomination} of candidates.pending())
    pending.push(review({source,clientId,infoHash,testItem,replacement,withdrawnWork,packNomination},"",operationId));
  if (sealed) for (const row of sealed.unfinished())
    if (!wake || wake.workId===row.workId)
      pending.push(review(row,"",row.operationId));

  function* holdings() {
    active();
    const works = wake ? [wake] : sweep!.page();
    for (const {workId} of works) {
      active();
      const family = ctx.workFamily(workId);
      if (!family) continue;
      if (sealed?.registered(family)) {
        for (const row of ctx.reviews(workId))
          yield review({workId,...row},"transfer:"+row.transfer.id);
      } else if (managed) {
        // A withdrawal nominates a registration, never an exception to
        // the managed library's remaining file and consumer checks.
        for (const {transfer:{clientId,nativeId:infoHash},due} of ctx.reviews(workId)) {
          if (clientId!==managed.clientId) continue;
          for (const source of ["books","screen"] as const) {
            const locator = {source,clientId,infoHash};
            const binding = managed.find(locator);
            if (!binding) continue;
            if (source==="screen" || binding.rootToken===null)
              yield {...review({...locator,withdrawnWork:workId},"binding:"+binding.key),due};
            else if (managed.eligible(binding,pass!.now()))
              yield {...review(locator,"binding:"+binding.key),due};
          }
        }
      } else if (wake) throw Error("Retirement storage unavailable");
    }
    active();
    if (!wake) sweep!.saveCursor(works.length===20 ? works.at(-1)!.workId : "");
  }
  if (!sweep || !managed || !candidates) return {pending,inventories:[holdings]};
  const { tests } = sweep;
  return {pending,inventories:[
    () => tests.pending().map((test: TestRequest): RetirementGroup => {
      const {kind, itemId, createdAt} = test;
      const source = kind === "book" ? "books" : "screen";
      const failed = deferred(`Test retirement deferred for ${kind} #${itemId}.`);
      return {
        createdAt, withdrawn:test.phase === "withdrawn", deferred:failed,
        inventory() {
          active();
          const registrations = tests.inventory(test);
          if (!registrations) return null;
          const members = [];
          for (const {clientId, hash} of registrations) {
            const locator = { source, clientId, infoHash:hash } as const;
            const binding = managed.find(locator);
            if (!binding || clientId !== managed.clientId || binding.media !== ({book:"books",movie:"movies",tv:"tv"})[kind])
              throw Error("Test registration ownership changed");
            // Deleting the catalog entry forgets the sealed publication.
            // Let ordinary withdrawal retire its sources while the full
            // proof is still available, then finish test cleanup.
            if (binding.requiresPublication) {
              if (!candidates.retired(locator)) return null;
              continue;
            }
            members.push({
              ...review({...locator,testItem:{kind,itemId}},"test:" + binding.key), deferred:failed,
              retired:() => candidates.retired(locator),
              seedFloor:() => candidates.seedFloor(binding),
              observe: () => candidates.observe(binding),
            });
          }
          return {
            members,
            transaction(effect) { active(); tests.transaction(effect); },
            withdraw: () => tests.withdraw(test,registrations),
            finish: () => tests.finish(test),
          };
        },
      };
    }),
    () => {
      const pending = candidates.pending();
      if (pending.length >= 5 || pending.filter(intent => intent.replacement || intent.packNomination).length >= 2) return [];
      const candidate = candidates.replacement();
      if (!candidate) return [];
      return [{
        ...review(candidate,"displaced:" + candidate.infoHash),
        deferred:deferred("Registration retirement was deferred; no broader removal will be attempted."),
      }];
    },
    function* bindings() {
      if (!batch) return;
      for (const binding of candidates.bindings(batch)) {
        if (managed.eligible(binding, pass!.now()))
          yield review({source:batch.source,clientId:binding.clientId,infoHash:binding.hash},"binding:" + binding.key);
      }
    },
    holdings,
  ]};
}

function transition(deadline:number|null, stage:string) {
  return deadline===null ? {to:"done" as const} : {to:"waiting" as const,stage,deadline};
}

async function run(ctx: ItemRetirement, now: () => number, pass?: RetirementPass, wake?: Wake, sweep?: Sweep, batch?: Batch) {
  ctx.active();
  const {pending,inventories} = inventory(ctx,pass,wake,sweep,batch);
  const budget = {limit:wake ? Infinity : 2, available: ctx.available};
  return (await beginRetirementPass(pending,now,inventories,budget)).deadline;
}

// Already-issued item commands carry their original journal identity.
export function resumeRetirement(ctx:ItemRetirement, command:Wake) {
  return run(ctx,Date.now,undefined,command).then(deadline=>transition(deadline,"retire"));
}

// A withdrawal must not rotate trackers, collect telemetry or inspect other seeds.
export function retirementWake(ctx:RetirementPass, command:Wake, stage:string) {
  return run(ctx,ctx.now,ctx,command).then(deadline=>transition(deadline,stage));
}

export async function processTorrentRetirements(ctx:RetirementPass, sweep:Sweep, batch:Batch) {
  for (const test of sweep.tests.pending()) {
    if (test.phase !== "testing") continue;
    ctx.active();
    sweep.tests.release(test);
  }
  await run(ctx,ctx.now,ctx,undefined,sweep,batch);
}
