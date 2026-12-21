import { underPressure } from "@podible/engine/retention";
import type { AppSettings } from "@podible/application/settings-schema";
import type { BookCatalog } from "../library/book-catalog";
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
import { methods, type BaseTurn, type Binding, type JobResult, type MaintenanceKind } from "./binding";
import { bindings as books } from "./bindings/books";
import { bindings as diagnosis } from "./bindings/diagnosis";
import { bindings as discovery } from "./bindings/discovery";
import { bindings as library } from "./bindings/library";
import { bindings as maintenance } from "./bindings/maintenance";
import { bindings as ordered } from "./bindings/ordered";
import { bindings as sync } from "./bindings/sync";
import { bindings as video } from "./bindings/video";

type Sources = Parameters<typeof books>[0] & Parameters<typeof diagnosis>[0] & Parameters<typeof discovery>[0]
  & Parameters<typeof library>[0] & Parameters<typeof maintenance>[0] & Parameters<typeof ordered>[0]
  & Parameters<typeof sync>[0] & Parameters<typeof video>[0];
type Providers = Parameters<typeof books>[1] & Parameters<typeof diagnosis>[1] & Parameters<typeof discovery>[1]
  & Parameters<typeof library>[1] & Parameters<typeof maintenance>[1] & Parameters<typeof ordered>[1]
  & Parameters<typeof sync>[1] & Parameters<typeof video>[1];
type Registered = { [K in JobName]: Binding<K> }[JobName];

// Only startup knows the union of adapter inputs. Each factory receives the
// scoped source and just its own provider overrides. Selectors are lazy.
function jobBindings(source: Sources, host: Providers,
  options: Options) {
  const getSettings = () => host.getSettings();
  const { onLog, modelProvider, itemServices, downloadNetworkAvailable } = host;
  const entries = [
    ...diagnosis(source, { assessScreenIssue: host.assessScreenIssue }),
    ...library(source, {
      getSettings, onLog, chapterDeps: options.chapterDeps ?? host.chapterDeps,
      coverDeps: options.coverDeps ?? host.coverDeps,
    }),
    ...sync(source, {
      getSettings, onLog, modelProvider, seerrSource: host.seerrSource,
      tvSyncServices: host.tvSyncServices, tvShadowServices: host.tvShadowServices,
      movieShadowServices: host.movieShadowServices,
    }),
    ...discovery(source, {
      getSettings, modelProvider, itemServices, recentWorkMatches: host.recentWorkMatches,
      bookFeedMatcher: host.bookFeedMatcher, movieFeedMatcher: host.movieFeedMatcher, tvFeedMatcher: host.tvFeedMatcher,
      indexerFeedSources: host.indexerFeedSources, indexerFeedMediaSources: host.indexerFeedMediaSources,
      indexerFeedGateway: host.indexerFeedGateway, backfill: options.backfill ?? host.backfill,
    }),
    ...maintenance(source, {
      getSettings, onLog, itemServices, transferMetricsAdapters: host.transferMetricsAdapters,
      stewardshipAdapters: host.stewardshipAdapters, retentionAdapters: host.retentionAdapters,
      tvRetentionAdapters: host.tvRetentionAdapters,
    }),
    ...books(source, {
      getSettings, onLog, modelProvider, downloadNetworkAvailable, bookTorrentClient: host.bookTorrentClient,
    }),
    ...video(source, {
      getSettings, modelProvider, downloadNetworkAvailable, onAcquisitionChange: host.onAcquisitionChange,
      movieServices: host.movieServices, tvServices: host.tvServices, onPlexChange: host.onPlexChange,
      connectPublisher: options.connectPublisher ?? host.connectPublisher, afterBatch: options.afterBatch ?? host.afterBatch,
    }),
    ...ordered(source, {
      getSettings, itemServices, downloadNetworkAvailable, crossSeedAdapters: host.crossSeedAdapters,
      movieServices: host.movieServices && {
        client: host.movieServices.client, ...methods(host.movieServices, "fetchMetainfo"),
      },
      tvServices: host.tvServices && {
        client: host.tvServices.client, ...methods(host.tvServices, "fetchMetainfo"),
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

type Options = Pick<Parameters<typeof discovery>[1], "backfill">
  & Pick<Parameters<typeof library>[1], "chapterDeps" | "coverDeps">
  & Pick<Parameters<typeof video>[1], "afterBatch" | "connectPublisher"> & {
  observeDisk?: typeof observeRetentionDisk;
  stallMs?: number;
};
type Scoped = Sources & Parameters<typeof advanceAcquisition>[0];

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

async function dispatch(source: Scoped, host: Providers, options: Options, admission: Admission,
  base: BaseTurn, copies: Set<string>) {
  const { kind, claim } = admission;
  const lookup = jobBindings(source, host, options);
  function call<K extends JobName>(name: K, turn: Parameters<Binding<K>["select"]>[1]) {
    const { operation, dependencies, input } = lookup(name).select(admission, turn);
    pending.set(dependencies, { kind, operation, input, check: base.check });
    try { return workerInvoker.invoke(name, operation, dependencies, input); }
    finally { pending.delete(dependencies); }
  }

  let next: JobResult;
  if (isMachineJob(kind)) {
    if (kind === "chapter_analysis" || kind === "torrent_reuse_backfill") next = await call(kind, base);
    else {
      const control = {
        operations: methods(source.operations, "get", "advance", "checkpoint", "wake"),
        registrations: methods(source.registrations, "admit", "assertWritable", "release", "settleAdd"),
        transaction: base.transaction,
      };
      return advanceAcquisition(control, claim, kind, base, id => {
        base.check();
        copies.add(id);
      }, turn => call(kind, turn));
    }
  } else if (isMaintenance(kind)) {
    if (!admission.exclusive) throw new Error("Maintenance requires exclusive admission");
    next = await call(kind, { ...base, maintenance: maintenanceReceipts(source.operations, claim, base.active) });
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

export async function runJobOperation(host: Providers & {
  repo: Parameters<typeof holdJobLease>[0] & {
    forExecution(check: () => void): Scoped;
    catalog: Pick<BookCatalog, "getBookRow">;
  };
}, admission: Admission, options: Options, copies: Set<string>) {
  const lease = holdJobLease(host.repo, admission);
  const { job, generation } = lease;
  const { kind, claim } = admission;
  let committing = false;
  try {
    const next = await withExecutionEffects({
      jobId: job.id, runId: claim.id, stepName: claim.stage, signal: lease.signal,
      timeoutMs: options.stallMs ?? defaultStallMs,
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
      if (options.observeDisk && await deferSearch(admission, () => host.getSettings(), options.observeDisk)) {
        active();
        return { to: "waiting" as const, stage: claim.stage, deadline: Date.now() + 60_000 };
      }
      check();
      const source = host.repo.forExecution(check);
      const base: BaseTurn = {
        job, generation, stage: claim.stage, state_json: claim.state_json, active, check,
        transaction: action => source.transaction(action),
        checkpoint(state, stage) {
          active();
          source.operations.checkpoint(claim, state, stage);
        },
      };
      return dispatch(source, host, options, admission, base, copies);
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
          onLog: host.onLog,
          book() {
            const book = job.book_id ? host.repo.catalog.getBookRow(job.book_id) : null;
            return book && { title: book.title, author: book.author };
          },
          send: (title, message) => sendPushoverNotification(host.getSettings(), { title, message }),
        }, job, result.code);
      } catch { /* Notification failure cannot replace the operation error. */ }
    }
    throw error;
  } finally {
    lease.stop();
  }
}
