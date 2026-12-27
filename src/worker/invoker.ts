import { withAgentUsageAccounting } from "../agent-usage";
import { settings } from "../runtime/persistence/accounts";
import { periodicPrefix } from "./periodic";
import { familyIdentity } from "@podible/application/formats";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../db/job-store";
import { catalog } from "../runtime/persistence/books";
import { operations } from "../runtime/persistence/jobs";

import { workerJobs } from "./job-connection";
import type { FamilyRegistration } from "../media/formats";
import type { TransferMetricsAdapters } from "../media/transfer-metrics-collect";
import { workerRegistrations } from "../runtime/family-host";
import { lifecycleIdentities } from "../runtime/lifecycle-catalog";
import type { Registration } from "@podible/engine/values/family";
import type { observeRetentionDisk } from "../media/retention-filesystem";
import { sendPushoverNotification } from "../notify";
import { currentEffects, defaultStallMs, withExecutionEffects } from "../runtime/execution-effects";
import { notifyJobFailure } from "./failure";
import { handlerTurn } from "./handler-turn";
import { holdJobLease } from "./job-operation";
import { maintenanceReceipts } from "./maintenance-operation";
import type { Admission } from "./operation-admission";
import { JOB_TYPES, isMachineJob, isOperationJob, jobPolicy, type JobName } from "../job-types";
import { methods, type Binding } from "./binding";

import type { BaseTurn, JobResult, MaintenanceKind } from "./turn";
import { discoveryBindings, indexerSources, type DiscoveryProviders } from "./bindings/discovery";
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
  const deferred = new Set<JobName>(["import", "torrent_reuse", "torrent_reuse_feed", "acquire", "movie_acquire", "tv_acquire", "item_lifecycle"]);
  for (const kind of JOB_TYPES) {
    if (Number(routes.has(kind)) + Number(deferred.has(kind)) !== 1)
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

async function dispatch(scoped: JobStore, ops: ReturnType<typeof operations>,
  lookup: ReturnType<typeof jobBindings>["lookup"], admission: Admission,
  base: BaseTurn) {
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
    next = await call(kind, base);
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

export function bindJobRunner(host: WorkerStartup, options: Options) {
  const installed = workerRegistrations(host);
  const identities = [...installed.map(familyIdentity), ...lifecycleIdentities(host.lifecycleReaders)];
  const {lookup} = jobBindings(host, options, installed);
  const { db, onLog } = host;
  const getSettings = host.getSettings.bind(host);
  const jobs = workerJobs(db).forFamilies(identities);
  const titles = catalog(db, jobs);
  const { stallMs } = options;
  return async function runJobOperation(admission: Admission) {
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
        const ops = operations(db, scoped.writeFence(db));
        const base: BaseTurn = {
          job, generation, stage: claim.stage, state_json: claim.state_json, active, check,
          transaction: scoped.transaction.bind(scoped),
          checkpoint(state, stage) {
            active();
            ops.checkpoint(claim, state, stage);
          },
        };
        return dispatch(scoped, ops, lookup, admission, base);
      });
      // An explicitly deferred synchronous writer may reuse the scoped
      // commands only inside the terminal fenced transaction.
      committing = true;
      try {
        lease.finish(next);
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

// Periodic supersession and billing belong to the job protocol. Other
// operation types need neither a job row nor execution-generation data.
export function bindScheduledJobs(host: WorkerStartup, options: Options) {
  const runJobOperation = bindJobRunner(host, options);
  const { db } = host;
  const jobs = workerJobs(db);
  const ops = operations(db);
  const config = settings(db);
  const accounting = {
    transaction: jobs.transaction.bind(jobs),
    getJsonState: config.getJsonState.bind(config),
    setJsonState: config.setJsonState.bind(config),
  };
  return async (admitted: Admission) => {
    const { kind, claim, jobId } = admitted;
    if (jobPolicy[kind].periodic && !claim.failures && !claim.state_json && !jobs.jobExecutionGeneration(jobId)) {
      const job = jobs.getJob(jobId)!;
      const prefix = periodicPrefix({ ...job, dedupe_key: jobs.jobDedupeKey(jobId) });
      const latest = prefix && jobs.latestJobByDedupePrefix(kind, prefix);
      if (latest && latest.id > jobId && (latest.status === "queued" || latest.status === "succeeded")) {
        ops.advance(claim, () => ({ to: "done" }));
        return;
      }
    }
    // A model response is billable even if the job loses its lease mid-call.
    await withAgentUsageAccounting(accounting, () => runJobOperation(admitted));
  };
}
