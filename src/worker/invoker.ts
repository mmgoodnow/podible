import { underPressure } from "@podible/engine/retention";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../db/job-store";
import { catalog } from "../runtime/persistence/books";
import { operations } from "../runtime/persistence/jobs";
import { registrations } from "../runtime/persistence/lifecycle";
import { workerJobs } from "./job-connection";
import { acquisitionRoot } from "../media/formats";
import type { observeRetentionDisk } from "../media/retention-filesystem";
import { sendPushoverNotification } from "../notify";
import { isExecutionInterruption } from "../runtime/execution-control";
import { currentEffects, defaultStallMs, withExecutionEffects } from "../runtime/execution-effects";
import { advanceAcquisition } from "./acquisition-operation";
import { notifyJobFailure } from "./failure";
import { handlerTurn } from "./handler-turn";
import { holdJobLease } from "./job-operation";
import { maintenanceReceipts } from "./maintenance-operation";
import type { Admission } from "./operation-admission";
import { JOB_TYPES, isMachineJob, isOperationJob, jobPolicy, type JobName } from "../job-types";
import type { Binding } from "./binding";
import type { BaseTurn, JobResult, MaintenanceKind } from "./turn";
import { bindings as books } from "./bindings/books";
import { bindings as diagnosis } from "./bindings/diagnosis";
import { bindings as discovery } from "./bindings/discovery";
import { bindings as library } from "./bindings/library";
import { bindings as maintenance } from "./bindings/maintenance";
import { bindings as ordered } from "./bindings/ordered";
import { bindings as sync } from "./bindings/sync";
import { bindings as video } from "./bindings/video";

type Discovery = Parameters<typeof discovery>[1];
type Maintenance = Parameters<typeof maintenance>[1];
type Sync = Parameters<typeof sync>[1];
type Video = Parameters<typeof video>[1];

// Only the composition root sees these provider overrides. No runtime
// handler receives the startup arguments, even through a narrower type.
export type WorkerStartup = {
  db: Database;
  getSettings(): AppSettings;
  onLog?(message: string): void;
  activeLocks?: Set<string>;
  shouldStop?(): boolean;
  downloadNetworkAvailable?(): Promise<boolean>;
  modelProvider?: Discovery["modelProvider"];
  itemServices?: Maintenance["itemServices"];
  assessScreenIssue?: Parameters<typeof diagnosis>[1]["assessScreenIssue"];
  bookTorrentClient?: Parameters<typeof books>[1]["bookTorrentClient"];
  chapterDeps?: Parameters<typeof library>[1]["chapterDeps"];
  coverDeps?: Parameters<typeof library>[1]["coverDeps"];
  seerrSource?: Sync["seerrSource"];
  tvSyncServices?: Sync["tvSyncServices"];
  movieShadowServices?: Sync["movieShadowServices"];
  tvShadowServices?: Sync["tvShadowServices"];
  recentWorkMatches?: Discovery["recentWorkMatches"];
  bookFeedMatcher?: Discovery["bookFeedMatcher"];
  movieFeedMatcher?: Discovery["movieFeedMatcher"];
  tvFeedMatcher?: Discovery["tvFeedMatcher"];
  indexerFeedSources?: Discovery["indexerFeedSources"];
  indexerFeedMediaSources?: Discovery["indexerFeedMediaSources"];
  indexerFeedGateway?: Discovery["indexerFeedGateway"];
  backfill?: Discovery["backfill"];
  transferMetricsAdapters?: Maintenance["transferMetricsAdapters"];
  stewardshipAdapters?: Maintenance["stewardshipAdapters"];
  retentionAdapters?: Maintenance["retentionAdapters"];
  tvRetentionAdapters?: Maintenance["tvRetentionAdapters"];
  crossSeedAdapters?: Parameters<typeof ordered>[1]["crossSeedAdapters"];
  movieServices?: Video["movieServices"];
  tvServices?: Video["tvServices"];
  afterBatch?: Video["afterBatch"];
  connectPublisher?: Video["connectPublisher"];
  onPlexChange?: Video["onPlexChange"];
  onAcquisitionChange?: Video["onAcquisitionChange"];
};
type Registered = { [K in JobName]: Binding<K> }[JobName];

function jobBindings(host: WorkerStartup, options: Options) {
  const getSettings = host.getSettings.bind(host);
  const { db, onLog, modelProvider, itemServices, downloadNetworkAvailable } = host;
  const entries = [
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
    ...discovery(db, {
      getSettings, modelProvider, itemServices, recentWorkMatches: host.recentWorkMatches,
      bookFeedMatcher: host.bookFeedMatcher, movieFeedMatcher: host.movieFeedMatcher, tvFeedMatcher: host.tvFeedMatcher,
      indexerFeedSources: host.indexerFeedSources, indexerFeedMediaSources: host.indexerFeedMediaSources,
      indexerFeedGateway: host.indexerFeedGateway, backfill: options.backfill ?? host.backfill,
    }),
    ...maintenance(db, {
      getSettings, onLog, itemServices, transferMetricsAdapters: host.transferMetricsAdapters,
      stewardshipAdapters: host.stewardshipAdapters, retentionAdapters: host.retentionAdapters,
      tvRetentionAdapters: host.tvRetentionAdapters,
    }),
    ...books(db, {
      getSettings, onLog, modelProvider, downloadNetworkAvailable, bookTorrentClient: host.bookTorrentClient,
    }),
    ...video(db, {
      getSettings, modelProvider, downloadNetworkAvailable, onAcquisitionChange: host.onAcquisitionChange,
      movieServices: host.movieServices, tvServices: host.tvServices, onPlexChange: host.onPlexChange,
      connectPublisher: options.connectPublisher ?? host.connectPublisher, afterBatch: options.afterBatch ?? host.afterBatch,
    }),
    ...ordered(db, {
      getSettings, itemServices, downloadNetworkAvailable, crossSeedAdapters: host.crossSeedAdapters,
      movieServices: host.movieServices && {
        client: host.movieServices.client, fetchMetainfo: host.movieServices.fetchMetainfo.bind(host.movieServices),
      },
      tvServices: host.tvServices && {
        client: host.tvServices.client, fetchMetainfo: host.tvServices.fetchMetainfo.bind(host.tvServices),
      },
    }),
  ] satisfies Registered[];
  const routes = new Map<JobName, Registered>();
  for (const entry of entries) {
    if (!isOperationJob(entry.kind) || typeof entry.select !== "function")
      throw Error("Invalid worker binding");
    if (routes.has(entry.kind)) throw Error("Duplicate worker binding: " + entry.kind);
    routes.set(entry.kind, entry);
  }
  for (const kind of JOB_TYPES) {
    const registered: typeof entries[number]["kind"] = kind;
    if (!routes.has(registered)) throw Error("Missing worker binding: " + kind);
  }
  return function lookup<K extends JobName>(kind: K): Binding<K> {
    const entry = routes.get(kind);
    if (!entry || entry.kind !== kind) throw Error("Mismatched worker binding");
    // The map cannot express the key / selector correlation checked above.
    return entry as Binding<K>;
  };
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
  lookup: ReturnType<typeof jobBindings>, admission: Admission,
  base: BaseTurn, copies: Set<string>) {
  const { kind, claim } = admission;
  function call<K extends JobName>(name: K, turn: Parameters<Binding<K>["select"]>[1]) {
    const { operation, dependencies, input } = lookup(name).select(admission, turn, scoped);
    pending.set(dependencies, { kind, operation, input, check: base.check });
    try { return workerInvoker.invoke(name, operation, dependencies, input); }
    finally { pending.delete(dependencies); }
  }

  let next: JobResult;
  if (isMachineJob(kind)) {
    if (kind === "chapter_analysis" || kind === "torrent_reuse_backfill") next = await call(kind, base);
    else {
      const journal = registrations(db, scoped.writeFence(db));
      const control = {
        operations: {
          get: ops.get.bind(ops), advance: ops.advance.bind(ops),
          checkpoint: ops.checkpoint.bind(ops), wake: ops.wake.bind(ops),
        },
        registrations: {
          admit: journal.admit.bind(journal), assertWritable: journal.assertWritable.bind(journal),
          release: journal.release.bind(journal), settleAdd: journal.settleAdd.bind(journal),
        },
        transaction: base.transaction,
      };
      return advanceAcquisition(control, claim, kind, base, id => {
        base.check();
        copies.add(id);
      }, turn => call(kind, turn));
    }
  } else if (isMaintenance(kind)) {
    if (!admission.exclusive) throw new Error("Maintenance requires exclusive admission");
    const maintenance = maintenanceReceipts({ checkpoint: ops.checkpoint.bind(ops) }, claim, base.active);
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
async function deferSearch(admission: Admission, getSettings: () => AppSettings, observe: typeof observeRetentionDisk) {
  const { kind, claim } = admission;
  const rootFor = acquisitionRoot(kind);
  if (!rootFor || claim.stage !== jobPolicy[kind].stage || claim.failures || claim.state_json !== null) return false;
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

export function bindJobRunner(host: WorkerStartup, options: Options) {
  const lookup = jobBindings(host, options);
  const { db, onLog } = host;
  const getSettings = host.getSettings.bind(host);
  const jobs = workerJobs(db);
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
        if (observeDisk && await deferSearch(admission, getSettings, observeDisk)) {
          active();
          return { to: "waiting" as const, stage: claim.stage, deadline: Date.now() + 60_000 };
        }
        check();
        const scoped = jobs.guarded(check);
        const ops = operations(db, scoped.writeFence(db));
        const base: BaseTurn = {
          job, generation, stage: claim.stage, state_json: claim.state_json, active, check,
          transaction: scoped.transaction.bind(scoped),
          checkpoint(state, stage) {
            active();
            ops.checkpoint(claim, state, stage);
          },
        };
        return dispatch(db, scoped, ops, lookup, admission, base, copies);
      });
      // An explicitly deferred synchronous writer may reuse the scoped
      // commands only inside the terminal fenced transaction.
      committing = true;
      try { lease.finish(next); } finally { committing = false; }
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
