import { withAgentUsageAccounting } from "../agent-usage";
import { settings } from "../runtime/persistence/accounts";
import { periodicPrefix } from "./periodic";
import { familyIdentity } from "@podible/application/formats";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../db/library-store";
import { operations } from "../runtime/persistence/operations";

import { workerStore } from "./connection";
import type { FamilyRegistration } from "../media/formats";
import type { TransferMetricsAdapters } from "../media/transfer-metrics-collect";
import { workerRegistrations } from "../runtime/family-host";
import { lifecycleCatalogs } from "../runtime/lifecycle-catalog";
import type { Registration } from "@podible/engine/values/family";
import type { observeRetentionDisk } from "../media/retention-filesystem";
import { handlerTurn } from "./handler-turn";
import { maintenanceReceipts } from "./maintenance-operation";
import type { Admission } from "./operation-admission";
import { serviceKinds, isMachine, isServiceKind, servicePolicy, type ServiceKind } from "../service-operations";
import { methods, type Binding } from "./binding";

import type { BaseTurn, ExecutionTurn, ServiceResult, MaintenanceKind } from "./turn";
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
  afterBatch?: TvInspectionStore["afterBatch"];
  transferMetricsAdapters?: TransferMetricsAdapters;
  activeLocks?: Set<string>;
  shouldStop?(): boolean;
  registrations?: readonly FamilyRegistration[];
  lifecycleReaders?: readonly Registration[];
};
type Registered = { [K in ServiceKind]: Binding<K> }[ServiceKind];

type TransferObserver=Parameters<typeof maintenance>[2];
function serviceBindings(host: WorkerStartup, options: WorkerOptions, registrations: readonly FamilyRegistration[], observe:TransferObserver,catalogs:ReturnType<typeof lifecycleCatalogs>) {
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
      tvSyncServices: host.tvSyncServices,
    }),
    ...maintenance(db, {
      getSettings, onLog, itemServices,
      stewardshipAdapters: host.stewardshipAdapters, retentionAdapters: host.retentionAdapters,
      tvRetentionAdapters: host.tvRetentionAdapters,
    },observe,catalogs),
  ] satisfies Registered[];
  const routes = new Map<ServiceKind, Registered>();
  for (const entry of entries) {
    if (!isServiceKind(entry.kind) || typeof entry.select !== "function")
      throw Error("Invalid worker binding");
    if (routes.has(entry.kind)) throw Error("Duplicate worker binding: " + entry.kind);
    routes.set(entry.kind, entry);
  }
  for (const kind of serviceKinds)
    if (!routes.has(kind)) throw Error("Missing operation binding: " + kind);

  function lookup<K extends ServiceKind>(kind: K): Binding<K> {
    const entry = routes.get(kind);
    if (!entry || entry.kind !== kind) throw Error("Mismatched worker binding");
    // The map cannot express the key / selector correlation checked above.
    return entry as Binding<K>;
  }
  return { lookup };
}

export type WorkerOptions = Pick<WorkerStartup, "backfill" | "chapterDeps" | "coverDeps" | "afterBatch"> & {
  observeDisk?: typeof observeRetentionDisk;
  publicationPending?():void;
  stallMs?: number;
};

// One synchronous handoff per selected binding. Observers can see the real pair,
// but copying, replacing or replaying the call does not authorize another one.
const pending = new WeakMap<object, { kind: ServiceKind; operation: unknown; input: unknown; check(): void }>();
export const workerInvoker = {
  invoke<D extends object, I, R>(kind: ServiceKind, operation: (dependencies: D, input: I) => R,
    dependencies: D, input: I): R {
    const permit = pending.get(dependencies);
    if (!permit || !pending.delete(dependencies) || permit.kind !== kind ||
        permit.operation !== operation || !Object.is(permit.input, input))
      throw Error("Missing worker invocation");
    permit.check();
    return operation(dependencies, input);
  },
};

function isMaintenance(kind: ServiceKind): kind is MaintenanceKind {
  return servicePolicy[kind].mode === "maintenance";
}

async function invokeService(scoped: LibraryStore, ops: ReturnType<typeof operations>,
  lookup: ReturnType<typeof serviceBindings>["lookup"], admission: Admission,
  base: BaseTurn) {
  const { kind, claim } = admission;
  function call<K extends ServiceKind>(name: K, turn: Parameters<Binding<K>["select"]>[1]) {
    const selected = lookup(name).select(admission, turn, scoped);
    return selected((operation, dependencies, input) => {
      pending.set(dependencies, { kind, operation, input, check: base.check });
      try { return workerInvoker.invoke(name, operation, dependencies, input); }
      finally { pending.delete(dependencies); }
    });
  }

  let next: ServiceResult;
  if (isMachine(kind)) {
    next = await call(kind, base);
  } else if (isMaintenance(kind)) {
    if (!admission.exclusive) throw new Error("Maintenance requires exclusive admission");
    const maintenance = maintenanceReceipts(methods(ops, "checkpoint"), claim, base.active);
    next = await call(kind, { ...base, maintenance });
  } else {
    next = await call(kind, handlerTurn(base));
  }
  return next === "done" ? { to: "done" as const } : next;
}

// Bind providers once. The dispatcher owns the lease, deadline and commit.
export function bindServices(host: WorkerStartup, options: WorkerOptions, observe?:TransferObserver) {
  const { db } = host;
  const installed = workerRegistrations(host);
  const catalogs = lifecycleCatalogs(host.lifecycleReaders);
  const identities = [...installed.map(familyIdentity), ...catalogs.map(c => c.identity)];
  const { lookup } = serviceBindings(host, options, installed, observe, catalogs);
  const store = workerStore(db).forFamilies(identities);
  const config = settings(db);
  const accounting = {
    transaction: store.transaction.bind(store),
    getJsonState: config.getJsonState.bind(config),
    setJsonState: config.setJsonState.bind(config),
  };
  return async (admitted: Admission, turn: ExecutionTurn) => {
    const { kind, claim, receipt, generation, book_id, release_id, dedupe_key } = admitted;
    const input_json = claim.input_json === "null" ? null : claim.input_json;
    if (servicePolicy[kind].periodic && !claim.failures && !claim.state_json && !generation) {
      const prefix = periodicPrefix({ type: kind, dedupe_key, book_id, release_id, payload_json: input_json });
      const latest = prefix && store.latestJobByDedupePrefix(kind, prefix);
      if (latest && latest.id > receipt && (latest.status === "queued" || latest.status === "succeeded"))
        return { to: "done" as const };
    }
    const scoped = store.guarded(turn.check);
    const ops = operations(db, scoped.writeFence(db));
    const base: BaseTurn = {
      ...turn, receipt, generation, book_id, release_id, dedupe_key, input_json,
      attempt_count: claim.failures + 1, stage: claim.stage, state_json: claim.state_json,
      checkpoint(state) {
        turn.active();
        ops.checkpoint(claim, state);
      },
    };
    // A model response is billable even if ownership changes mid-call.
    return withAgentUsageAccounting(accounting, () => invokeService(scoped, ops, lookup, admitted, base));
  };
}
