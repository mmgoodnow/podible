import { underPressure } from "@podible/engine/retention";
import { familyById, familyByStorage, familyIdentity, orderedJobs } from "@podible/application/formats";
import { itemCommand } from "@podible/application/item-command";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../db/job-store";
import { catalog } from "../runtime/persistence/books";
import { itemJobs, operations } from "../runtime/persistence/jobs";

import { workerJobs } from "./job-connection";
import type { FamilyRegistration } from "../media/formats";
import type { TransferMetricsAdapters } from "../media/transfer-metrics-collect";
import { workerRegistrations } from "../runtime/family-host";
import { lifecycleIdentities } from "../runtime/lifecycle-catalog";
import { admitRemainder } from "../runtime/persistence/engine-remainder";
import type { Registration } from "@podible/engine/values/family";
import type { observeRetentionDisk } from "../media/retention-filesystem";
import { sendPushoverNotification } from "../notify";
import { isExecutionInterruption } from "../runtime/execution-control";
import { currentEffects, defaultStallMs, withExecutionEffects } from "../runtime/execution-effects";
import { dispatchLifecycle } from "./bindings/lifecycle";
import { consumeSelection } from "./job-operation";
import { notifyJobFailure } from "./failure";
import { handlerTurn } from "./handler-turn";
import { holdJobLease } from "./job-operation";
import { maintenanceReceipts } from "./maintenance-operation";
import type { Admission } from "./operation-admission";
import { JOB_TYPES, isMachineJob, isOperationJob, jobPolicy, type JobName } from "../job-types";
import { methods, type Binding } from "./binding";

import type { BaseTurn, JobResult, MaintenanceKind } from "./turn";
import { discoveryBindings, feedOwner, indexerSources, type DiscoveryProviders } from "./bindings/discovery";
import type { TorrentClient } from "../media/torrent-client";
import type { MovieServices } from "../movies/operations";
import type { TvServices } from "../tv/runtime";
import type { TvInspectionStore } from "../tv/inspection";
import type { CrossSeedAdapters } from "../media/cross-seed";
import { bindings as diagnosis } from "./bindings/diagnosis";
import { bindings as library } from "./bindings/library";
import { bindings as maintenance } from "./bindings/maintenance";
import { bindings as sync } from "./bindings/sync";

// Startup accepts the union of provider overrides, but each selector below
// receives only its own providers, never the host or the dispatch controls.
export type WorkerStartup = DiscoveryProviders & Parameters<typeof maintenance>[1] &
  Parameters<typeof diagnosis>[1] & Parameters<typeof library>[1] & Parameters<typeof sync>[1] & {
  db: Database;
  bookTorrentClient?: TorrentClient;
  movieServices?: MovieServices;
  tvServices?: TvServices;
  crossSeedAdapters?: CrossSeedAdapters;
  downloadNetworkAvailable?(): Promise<boolean>;
  onAcquisitionChange?(): void;
  onPlexChange?(section: string, wake: () => void): () => void;
  connectPublisher?(): void;
  afterBatch?: TvInspectionStore["afterBatch"];
  transferMetricsAdapters?: TransferMetricsAdapters;
  activeLocks?: Set<string>;
  shouldStop?(): boolean;
  registrations?: readonly FamilyRegistration[];
  lifecycleReaders?: readonly Registration[];
};
type Registered = { [K in JobName]: Binding<K> }[JobName];
const acquisitions = new Set<JobName>(["acquire", "movie_acquire", "tv_acquire", "item_lifecycle"]);

function jobBindings(host: WorkerStartup, options: Options, registrations: readonly FamilyRegistration[]) {
  const { db, onLog, modelProvider, itemServices } = host;
  const getSettings = host.getSettings.bind(host);
  const feeds = registrations.flatMap(entry => entry.adapter === "ordered" ? [] : indexerSources(entry));
  const entries = [
    ...discoveryBindings(db, {
      getSettings, indexerFeedMediaSources: host.indexerFeedMediaSources,
      indexerFeedSources: host.indexerFeedSources, indexerFeedGateway: host.indexerFeedGateway,
      backfill: options.backfill ?? host.backfill,
    }, feeds),
    ...diagnosis(db, { assessScreenIssue: host.assessScreenIssue }),
    ...library(db, {
      getSettings, onLog, chapterDeps: options.chapterDeps ?? host.chapterDeps,
      coverDeps: options.coverDeps ?? host.coverDeps,
    }),
    ...sync(db, {
      getSettings, onLog, modelProvider, seerrSource: host.seerrSource,
      tvSyncServices: host.tvSyncServices, tvShadowServices: host.tvShadowServices,
      movieShadowServices: host.movieShadowServices,
    }),
    ...maintenance(db, {
      getSettings, onLog, itemServices,
      stewardshipAdapters: host.stewardshipAdapters, retentionAdapters: host.retentionAdapters,
      tvRetentionAdapters: host.tvRetentionAdapters,
    }),
  ] satisfies Registered[];
  const routes = new Map<JobName, Registered>();
  for (const entry of entries) {
    if (!isOperationJob(entry.kind) || typeof entry.select !== "function")
      throw Error("Invalid worker binding");
    if (routes.has(entry.kind)) throw Error("Duplicate worker binding: " + entry.kind);
    routes.set(entry.kind, entry);
  }
  // Fail closed during the integration interval. Keeping this list explicit
  // prevents a lost binding from silently becoming a successful no-op.
  const deferred = new Set<JobName>(["import", "torrent_reuse", "movie_reconcile",
    "tv_reconcile", "torrent_reuse_feed"]);
  for (const kind of JOB_TYPES) {
    if (Number(routes.has(kind)) + Number(deferred.has(kind)) + Number(acquisitions.has(kind)) !== 1)
      throw Error("Missing or ambiguous operation binding: " + kind);
  }
  function lookup<K extends JobName>(kind: K): Binding<K> {
    if (deferred.has(kind)) throw Error("Lifecycle route awaiting integration: " + kind);
    const entry = routes.get(kind);
    if (!entry || entry.kind !== kind) throw Error("Mismatched worker binding");
    // The map cannot express the key / selector correlation checked above.
    return entry as Binding<K>;
  }
  return { lookup };
}

type Options = Pick<WorkerStartup, "backfill" | "chapterDeps" | "coverDeps" | "afterBatch" | "connectPublisher"> & {
  observeDisk?: typeof observeRetentionDisk;
  stallMs?: number;
};

// One synchronous handoff per selected job. Observers can see the real pair,
// but copying, replacing or replaying the call does not authorize another one.
const pending = new WeakMap<object, { kind: JobName; operation: unknown; input: unknown; check(): void }>();
export const workerInvoker = {
  invoke<D extends object, I, R>(kind: JobName, operation: (dependencies: D, input: I) => R,
    dependencies: D, input: I): R {
    const permit = pending.get(dependencies);
    if (!permit || !pending.delete(dependencies) || permit.kind !== kind ||
        permit.operation !== operation || !Object.is(permit.input, input))
      throw Error("Missing worker invocation");
    permit.check();
    return operation(dependencies, input);
  },
};

function isMaintenance(kind: JobName): kind is MaintenanceKind {
  return jobPolicy[kind].mode === "maintenance";
}

async function dispatch(db: Database, scoped: JobStore, ops: ReturnType<typeof operations>,
  lookup: ReturnType<typeof jobBindings>["lookup"], admission: Admission,
  base: BaseTurn, host: WorkerStartup) {
  const { kind, claim } = admission;
  function call<K extends JobName>(name: K, turn: Parameters<Binding<K>["select"]>[1]) {
    const selected = lookup(name).select(admission, turn, scoped);
    return selected((operation, dependencies, input) => {
      pending.set(dependencies, { kind, operation, input, check: base.check });
      try { return workerInvoker.invoke(name, operation, dependencies, input); }
      finally { pending.delete(dependencies); }
    });
  }

  let next: JobResult;
  if (isMachineJob(kind)) {
    if (kind === "chapter_analysis" || kind === "torrent_reuse_backfill") next = await call(kind, base);
    else {
      if (!acquisitions.has(kind))
        throw Error("Lifecycle route awaiting integration: " + kind);
      consumeSelection(admission, kind, base.job);
      const family = scoped.acquisitionFamily(base.job);
      return dispatchLifecycle(db, base, host.getSettings(), {
        movie: host.movieServices?.library, tv: host.tvServices?.library,
        probe: kind === "tv_acquire" ? host.tvServices?.probe : host.movieServices?.probe,
      }, family, host.lifecycleReaders);
    }
  } else if (isMaintenance(kind)) {
    if (!admission.exclusive) throw new Error("Maintenance requires exclusive admission");
    const maintenance = maintenanceReceipts(methods(ops, "checkpoint"), claim, base.active);
    next = await call(kind, { ...base, maintenance });
  } else {
    const handler = handlerTurn(base);
    try { next = await call(kind, handler.turn); }
    catch (error) { return handler.suspension(error); }
  }
  return next === "done" ? { to: "done" as const } : next;
}

// Only defer an unstarted search. Partial selections, transfers and
// registrations awaiting acknowledgement must always be reconciled.
async function deferSearch(admission: Admission, resolveRoot: () => ((settings: AppSettings) => string) | undefined,
  getSettings: () => AppSettings, observe: typeof observeRetentionDisk) {
  const { kind, claim } = admission;
  if (claim.stage !== jobPolicy[kind].stage || claim.failures || claim.state_json !== null) return false;
  const rootFor = resolveRoot();
  if (!rootFor) return false;
  const settings = getSettings();
  const root = rootFor(settings);
  if (!root || settings.retention.minimumFreeBytes <= 0) return false;
  try {
    const disk = await observe(root);
    return disk.state !== "unknown" && underPressure(disk.availableBytes, settings.retention.minimumFreeBytes);
  } catch (error) {
    if (isExecutionInterruption(error)) throw error;
    return true;
  }
}

// Check the installed catalog before the scheduler can take a lease. A
// successful preflight never substitutes for validating the live reservation.
function checkPendingFamilies(db: Database, jobs: JobStore, readers: readonly Registration[] = []) {
  const installed = jobs.familyIdentities;
  for (const job of jobs.pendingJobs()) {
    if (job.type === orderedJobs.feed) {
      const family = feedOwner(job.payload_json);
      if (family !== null) familyById(family, installed);
    }
    if (job.type !== orderedJobs.acquire) continue;
    const command = itemCommand.parse(JSON.parse(job.payload_json ?? "null"));
    const stored = itemJobs(db, jobs).family(command.workId);
    const identity = familyByStorage(stored, installed);
    if (identity.adapter !== "ordered" || (command.feed && command.feed.family !== identity.family))
      throw Error("Mismatched acquisition family");
    const reader = readers.find(r => r.catalog?.family === identity.family);
    if (reader && !reader.catalog!.entries.some(entry => entry.catalog.work === command.workId))
      throw Error("Unsupported pending catalog work");
    if (command.action !== "retire" && jobs.acquisitionFamily(job) !== identity)
      throw Error("Mismatched acquisition family");
  }
}

export function bindJobRunner(host: WorkerStartup, options: Options) {
  const installed = workerRegistrations(host);
  const identities = [...installed.map(familyIdentity), ...lifecycleIdentities(host.lifecycleReaders)];
  const {lookup} = jobBindings(host, options, installed);
  const { db, onLog } = host;
  const getSettings = host.getSettings.bind(host);
  const jobs = workerJobs(db).forFamilies(identities);
  checkPendingFamilies(db, jobs, host.lifecycleReaders);
  const titles = catalog(db, jobs);
  const { stallMs, observeDisk } = options;
  return async function runJobOperation(admission: Admission, copies: Set<string>) {
    const lease = holdJobLease(db, admission);
    const { job, generation } = lease;
    const { kind, claim } = admission;
    let committing = false;
    try {
      const next = await withExecutionEffects({
        jobId: job.id, runId: claim.id, stepName: claim.stage, signal: lease.signal,
        timeoutMs: stallMs ?? defaultStallMs,
      }, async () => {
        const effects = currentEffects()!;
        function check() {
          lease.assertOwned();
          if (!committing) effects.check();
        }
        function active() {
          lease.assertOwned();
          if (!committing) effects.progress();
        }
        check();
        const scoped = jobs.guarded(check);
        if (observeDisk && await deferSearch(admission, () => {
          if (kind === "acquire") return settings => settings.libraryRoot;
          if (kind === "movie_acquire") return settings => settings.movies.managedRoot;
          if (kind === "tv_acquire") return settings => settings.tv.managedRoot;
        }, getSettings, observeDisk)) {
          active();
          return { to: "waiting" as const, stage: claim.stage, deadline: Date.now() + 60_000 };
        }
        check();
        const ops = operations(db, scoped.writeFence(db));
        const base: BaseTurn = {
          job, generation, stage: claim.stage, state_json: claim.state_json, active, check,
          transaction: scoped.transaction.bind(scoped),
          checkpoint(state, stage) {
            active();
            ops.checkpoint(claim, state, stage);
          },
        };
        return dispatch(db, scoped, ops, lookup, admission, base, host);
      });
      // An explicitly deferred synchronous writer may reuse the scoped
      // commands only inside the terminal fenced transaction.
      committing = true;
      try {
        if (typeof next !== "function" && next.to === "handoff") {
          // Releasing the existing reservation and claiming the uncovered
          // items must either both commit or leave the old worker resumable.
          const items = next.remainingItems;
          jobs.transaction(() => {
            lease.finish({to:"done"});
            admitRemainder(db, jobs, job.id, items);
          });
        } else lease.finish(next);
      } finally { committing = false; }
    } catch (error) {
      const result = lease.fail(error);
      if (result.deferred) return;
      if (result.failed && isMachineJob(kind) && kind !== "chapter_analysis" && kind !== "torrent_reuse_backfill") {
        lease.stop();
        try {
          await notifyJobFailure({
            onLog,
            book() {
              const book = job.book_id ? titles.getBookRow(job.book_id) : null;
              return book && { title: book.title, author: book.author };
            },
            send: (title, message) => sendPushoverNotification(getSettings(), { title, message }),
          }, job, result.code);
        } catch { /* Notification failure cannot replace the operation error. */ }
      }
      throw error;
    } finally {
      lease.stop();
    }
  };
}
