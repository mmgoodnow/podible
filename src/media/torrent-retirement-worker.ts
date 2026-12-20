import type { Access } from "../runtime/store-ports";
import { z } from "zod";
import { log, type LogSink } from "@podible/application/capabilities";
import { ownsMaintenance, type Maintenance, type Stores } from "../runtime/capabilities";
import { beginRetirementPass, type RetirementGroup } from "@podible/engine/retirement";
import type { JobRow } from "../app-types";
import { observedSeedFloor, findBinding, stewardshipBindingPage, verifyStewardshipDirectory } from "./torrent-stewardship";
import { daemonRemovalProof, privateRetirementDaemon, type RetirementDaemon } from "./torrent-retirement-transmission";
import { TorrentRetirement, type TorrentRetirementAdapters } from "./torrent-retirement";
import { withRegistrationLock } from "./torrent-use";
import { retireDaemonRecord } from "./transfer-controls";
import { sealedRegistration } from "./torrent-retirement-sealed";
import type { ItemServices } from "./item-family";
import type { Transfer } from "@podible/application/item-command";
import type { TestRequest } from "./test-requests";
import { nextPackRetirementCandidate } from "../tv/pack-retirement-discovery";

type Operation = Parameters<TorrentRetirement["execute"]>[2];
type Nomination = Omit<Operation,"operationId"> | {workId:string;transfer:Transfer;due?:number};
type RetirementStores = Stores<"itemJobs" | "setJsonState" | "jobDedupeKey"> & {
  readonly repo: ConstructorParameters<typeof TorrentRetirement>[0] &
    Parameters<typeof nextPackRetirementCandidate>[0] & Parameters<Access<"testRequests">["testRequests"]["withdraw"]>[0];
};

type Context = RetirementStores & LogSink & Maintenance<"key"|"reserve"> & {itemServices?:Partial<ItemServices>};
type Wake = {workId:string;id:string};

function inventory(ctx:Context, active:()=>void, wake?:Wake, sweep?:{
  service:TorrentRetirement; daemon:RetirementDaemon; job:JobRow;
  batch?:{source:"books"|"screen";offset:number}; now:()=>number;
}) {
  const {repo,maintenance} = ctx, limit = 2;
  const services = ctx.itemServices?.retirement ? ctx.itemServices as ItemServices : undefined;
  const store = repo.itemJobs?.retirement;
  const deferred = (message:string) => () => {
    active();
    log(ctx, "[stewardship] "+message);
  };
  function review(operation:Nomination,key:string,prior?:string) {
    const {clientId,nativeId} = "transfer" in operation ? operation.transfer :
      {clientId:operation.clientId,nativeId:operation.infoHash};
    const ref = {clientId,infoHash:nativeId};
    return {
      clientId,nativeId,due:"transfer" in operation ? operation.due : undefined,
      busy:() => repo.registrations.review(ref).status!=="idle",
      deferred:wake ? undefined : deferred("Record retirement deferred; existing claims remain protected."),
      run:() => withRegistrationLock(ref,async () => {
        active();
        const operationId = prior ?? ("transfer" in operation && wake ? wake.id : maintenance?.reserve(key,limit));
        if (!operationId) return {status:"blocked" as const};
        if ("transfer" in operation) {
          if (!services) throw Error("Missing registration client");
          const {binding,...evidence} = sealedRegistration(ctx,services,operation.workId,operation.transfer,operationId);
          return retireDaemonRecord(services.retirement,binding,{...evidence,active});
        }
        if (!sweep) throw Error("Missing maintenance ownership");
        return sweep.service.execute(ctx,sweep.job,{...operation,operationId});
      }),
    };
  }
  const pending = [];
  if (sweep && !wake) for (const {operationId,source,clientId,infoHash,testItem,packNomination} of sweep.service.pending())
    pending.push(review({source,clientId,infoHash,testItem,packNomination},"",operationId));
  if (services) for (const row of store.unfinished())
    if (!wake || wake.workId===row.workId)
      pending.push(review(row,"",row.operationId));

  function* holdings() {
    if (!store) return;
    const cursor = "retirement-work-cursor";
    active();
    const works = wake ? [wake] : store.page(repo.getJsonState<string>(cursor) ?? "");
    for (const {workId} of works) {
      active();
      const family = store.workFamily(workId);
      if (!family) continue;
      const registered = services?.families.filter(f=>f.family===family);
      if (registered?.length===1) {
        for (const row of store.reviews(workId))
          yield review({workId,...row},"transfer:"+row.transfer.id);
      } else if (wake && sweep) {
        // A withdrawal nominates a registration, never an exception to
        // the managed library's remaining file and consumer checks.
        for (const {transfer:{clientId,nativeId:infoHash},due} of store.reviews(workId)) {
          if (clientId!==sweep.daemon.clientId) continue;
          for (const source of ["books","screen"] as const) {
            const locator = {source,clientId,infoHash};
            const binding = findBinding(repo,locator);
            if (binding && sweep.service.reviewOrphan(binding,sweep.now()).eligible)
              yield {...review(locator,"binding:"+binding.key),due};
          }
        }
      } else if (wake) throw Error("Retirement storage unavailable");
    }
    active();
    if (!wake) repo.setJsonState(cursor,works.length===20 ? works.at(-1)!.workId : "");
  }
  if (wake || !sweep) return {pending,inventories:[holdings]};
  const {service,daemon,batch,now} = sweep;
  return {pending,inventories:[
    () => (ctx.repo.testRequests?.pending() ?? []).map((test: TestRequest): RetirementGroup => {
      const {kind, itemId, createdAt} = test;
      const source = kind === "book" ? "books" : "screen";
      const failed = deferred(`Test retirement deferred for ${kind} #${itemId}.`);
      return {
        createdAt, withdrawn:test.phase === "withdrawn", deferred:failed,
        inventory() {
          active();
          const registrations = ctx.repo.testRequests.inventory(test);
          if (!registrations) return null;
          const members = registrations.map(({clientId, hash}) => {
            const locator = { source, clientId, infoHash:hash } as const;
            const binding = findBinding(ctx.repo,locator);
            if (!binding || clientId !== daemon.clientId || binding.media !== ({book:"books",movie:"movies",tv:"tv"})[kind])
              throw Error("Test registration ownership changed");
            return {
              ...review({...locator,testItem:{kind,itemId}},"test:" + binding.key), deferred:failed,
              retired:() => ctx.repo.registrations.review(locator).status === "retired",
              seedFloor:() => observedSeedFloor(ctx.repo,binding),
              async observe() {
                await verifyStewardshipDirectory(ctx.repo,binding);
                active();
                return daemonRemovalProof(binding,await daemon.read(binding),now());
              },
            };
          });
          return {
            members,
            transaction(effect) { active(); ctx.repo.transaction(effect); },
            withdraw: () => ctx.repo.testRequests.withdraw(ctx.repo,test,registrations),
            finish: () => ctx.repo.testRequests.finish(test),
          };
        },
      };
    }),
    () => {
      const pending = service.pending();
      if (pending.length >= 5 || pending.filter(intent => intent.packNomination).length >= 2) return [];
      const candidate = nextPackRetirementCandidate(ctx.repo,daemon.clientId);
      if (!candidate) return [];
      return [{
        ...review(candidate,"pack:" + candidate.infoHash),
        deferred:deferred("Pack retirement was deferred; no broader removal will be attempted."),
      }];
    },
    function* bindings() {
      if (!batch) return;
      const current = stewardshipBindingPage(ctx.repo, batch.source, batch.offset, 50, daemon.clientId);
      for (const binding of current.bindings) {
        if (service.reviewOrphan(binding, now()).eligible)
          yield review({source:batch.source,clientId:binding.clientId,infoHash:binding.hash},"binding:" + binding.key);
      }
    },
    holdings,
  ]};
}

// Drain already-issued work commands with their original journal identity.
export function resumeRetirement(ctx:Context, command:Wake, active:()=>void) {
  active();
  return run(ctx,active,Date.now,command).then(deadline=>transition(deadline,"retire"));
}

function transition(deadline:number|null, stage:string) {
  return deadline===null ? {to:"done" as const} : {to:"waiting" as const,stage,deadline};
}

// A withdrawal is a deadline for a scoped review, not a request to poll
// unrelated providers, rotate trackers, or inspect every optimistic seed.
export function retirementWake(ctx:Context & {stewardshipAdapters?:{retirement?:TorrentRetirementAdapters}},job:JobRow,stage:string) {
  if (job.type!=="torrent_stewardship_collect") return;
  const key = ctx.repo.jobDedupeKey(job.id);
  if (!key?.startsWith("retirement:")) return;
  if (!ownsMaintenance(ctx)) throw Error("Retirement requires exclusive maintenance");
  const {operationId:id} = z.strictObject({operationId:z.string().uuid()}).parse(JSON.parse(job.payload_json ?? "{}"));
  const prefix = "retirement:"+id+":";
  const workId = key.slice(prefix.length);
  if (!key.startsWith(prefix) || !workId) throw Error("Invalid retirement wake");
  return pass(ctx,job,ctx.stewardshipAdapters?.retirement ?? {},undefined,{workId,id})
    .then(deadline=>transition(deadline,stage));
}

export async function processTorrentRetirements(ctx:Context, job:JobRow,
  batch:{source:"books"|"screen";offset:number}, adapters:TorrentRetirementAdapters = {}) {
  if (ownsMaintenance(ctx)) await pass(ctx,job,adapters,batch);
}

async function pass(ctx:Context,job:JobRow,adapters:TorrentRetirementAdapters,
  batch?:{source:"books"|"screen";offset:number},wake?:Wake) {
  if (!ownsMaintenance(ctx)) throw Error("Missing retirement lease");
  const active = ctx.assertOperationActive;
  if (!wake) for (const test of ctx.repo.testRequests?.pending() ?? []) {
    if (test.phase !== "testing") continue;
    active();
    ctx.repo.testRequests.release(test);
  }
  let daemon = adapters.daemon;
  if (daemon===undefined) try { daemon=privateRetirementDaemon(); } catch { /* Other storage may be available. */ }
  const now = adapters.now ?? Date.now;
  const service = new TorrentRetirement(ctx.repo,{...adapters,daemon});
  return run(ctx,active,now,wake,daemon ? {service,daemon,batch,job,now} : undefined);
}

async function run(ctx:Context,active:()=>void,now:()=>number,wake?:Wake,sweep?:Parameters<typeof inventory>[3]) {
  const {pending,inventories} = inventory(ctx,active,wake,sweep);
  const budget = {limit:wake ? Infinity : 2,available:()=>ctx.repo.registrations.pending().length<5};
  return (await beginRetirementPass(pending,now,inventories,budget)).deadline;
}
