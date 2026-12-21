import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { identity, settings as configuration } from "../persistence/accounts";
import { operations } from "../persistence/jobs";
import { intake } from "../persistence/lifecycle";
import { readMigrationCoverage } from "../persistence/queries";
import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { planLibraryMigration, previewLibraryMigration } from "../../application/admin-migration";
import { advanceRehearsal, prepareRehearsal, rehearsalStatus } from "../../application/admin-rehearsal";
import { operationalView } from "../../application/admin-activity";
import { confirmImport, importInventory, importReview, plexServers, retryCopyDispatch, selectServer, users } from "../../application/admin-web";
import { bindLibraryRefresh, refreshLibrary } from "../../application/library-refresh";
import { bindPlexSelection, cachedServers, labelSanitizer, machineId, publicServers, storeServers } from "../../application/plex-selection";
import { planReads, previewReads } from "../../media/library-migration";
import { bindAdvance, bindPreparation, latestRehearsal } from "../../media/library-rehearsal";
import { retryCopyDispatch as retryStopped } from "../../media/reuse-dispatch";
import { stewardshipConnection, type StewardshipConnection } from "../../media/torrent-stewardship";
import { decodePlexTokenExpiry, fetchPlexServerDevices, type PlexServerDevice } from "../../plex";
import { adminWebRouter } from "../../rpc/admin-web-router";
import type { AdminTransmissionReader } from "../admin-torrents";
import { bindActivity } from "./admin-activity";
import { bind, type RpcServices } from "./binding";

export type AdminWebDependencies = {
  inventoryConnection?: StewardshipConnection;
  migrationFetcher?: typeof fetch;
  now?: () => number;
  fetchPlexServers?: (settings: AppSettings) => Promise<PlexServerDevice[]>;
  transmission?: AdminTransmissionReader | null;
};

export function bindings(db: Database, jobs: JobStore, bookTorrentClient?: RpcServices["bookTorrentClient"],
  options: AdminWebDependencies = {}) {
  const accounts = identity(db);
  const beforeWrite = jobs.writeFence(db);
  const config = configuration(db, beforeWrite);
  const imports = intake(db, beforeWrite);
  const queue = operations(db, beforeWrite);
  const coverage = readMigrationCoverage(db);
  const activity = bindActivity(db, jobs, options.transmission, bookTorrentClient);
  const transaction = jobs.transaction.bind(jobs);
  const getJsonState = config.getJsonState.bind(config);
  const setJsonState = config.setJsonState.bind(config);
  const rehearsal = { transaction, getJsonState, setJsonState, getSettings: config.ensureSettings.bind(config) };
  const selection = {
    transaction, getJsonState, setJsonState,
    readSettings: config.readSettings.bind(config),
    selectPlexMachine: config.selectPlexMachine.bind(config),
  };
  const refresh = {
    transaction, createJob: jobs.createJob.bind(jobs), listJobsByType: jobs.listJobsByType.bind(jobs),
  };
  const retry = { operations: { retryFailed: queue.retryFailed.bind(queue) } };

  // Each validated call owns a lazy snapshot. Commits and owner checks read again.
  const readCurrent = () => config.readSettings() ?? defaultSettings();
  function snapshot() {
    let current: AppSettings | undefined;
    return () => current ??= readCurrent();
  }

  const routes = adminWebRouter.routes;
  const now = () => (options.now ?? Date.now)();
  const fetchServers = options.fetchPlexServers ?? fetchPlexServerDevices;
  const migration = (settings: () => AppSettings) => {
    let sanitize: ReturnType<typeof labelSanitizer> | undefined;
    return { fetcher: options.migrationFetcher, now,
      label: (value: string) => (sanitize ??= labelSanitizer(settings()))(value) };
  };
  const review = (settings: () => AppSettings) => (input: { query: string; offset: number }) =>
    imports.review(input, labelSanitizer(settings()));

  return [
    bind(routes.migrationPlan, planLibraryMigration, () => {
      const settings = snapshot();
      return planReads(settings, coverage, migration(settings));
    }),
    bind(routes.migrationPreview, previewLibraryMigration, (_, { source }) => {
      const settings = snapshot();
      return previewReads(settings, source, migration(settings));
    }),
    bind(routes.migrationRehearsal, rehearsalStatus, () => ({ latest: () => latestRehearsal({ getJsonState }) })),
    bind(routes.prepareMigrationRehearsal, prepareRehearsal, (_, input) => {
      const settings = snapshot();
      return bindPreparation(rehearsal, settings, input, migration(settings));
    }),
    bind(routes.advanceMigrationRehearsal, advanceRehearsal, (_, { id }) => bindAdvance(rehearsal, id)),
    bind(routes.importReview, importReview, () => ({ review: review(snapshot()) })),
    bind(routes.importInventory, importInventory, (_, { transmission }) => {
      const settings = snapshot();
      return {
        scan: input => imports.scan(settings(), input, transmission ? options.inventoryConnection ?? stewardshipConnection({}) : null),
        review: review(settings),
      };
    }),
    bind(routes.confirmImport, confirmImport, () => ({
      confirm: input => imports.confirm(input),
      review: review(snapshot()),
    })),
    bind(routes.users, users, () => ({
      accounts() {
        const label = labelSanitizer(readCurrent());
        return accounts.listUsers().map(user => ({
          id: user.id, provider: user.provider, username: label(user.username),
          displayName: user.display_name === null ? null : label(user.display_name), isAdmin: user.is_admin === 1,
          createdAt: user.created_at, updatedAt: user.updated_at,
        }));
      },
    })),
    bind(routes.plexServers, plexServers, () => {
      const settings = snapshot();
      const ownerChanged = () => readCurrent().auth.plex.ownerToken !== settings().auth.plex.ownerToken;
      return {
        now, ownerChanged,
        owner() {
          const current = settings(), { ownerToken, machineId: id } = current.auth.plex;
          const expiry = decodePlexTokenExpiry(ownerToken);
          return {
            ownerTokenConfigured: Boolean(ownerToken),
            ownerTokenExpired: ownerToken && expiry.expSeconds !== null ? expiry.expired : null,
            selectedMachineId: machineId.safeParse(id).success && labelSanitizer(current)(id) === id ? id : null,
          };
        },
        cached() {
          const entry = cachedServers({ getJsonState }, settings(), now());
          return entry && { servers: entry.servers, fetchedAtMs: entry.fetchedAtMs };
        },
        async discover() {
          const current = settings();
          const fetched = await fetchServers(current);
          if (ownerChanged()) throw new Error("Owner identity changed");
          const servers = publicServers(fetched.filter(server => server.provides.includes("server")), current);
          storeServers({ setJsonState }, current, servers, now());
          return servers;
        },
      };
    }),
    bind(routes.selectPlexServer, selectServer, () => ({
      selection: () => bindPlexSelection(selection, fetchServers, now),
    })),
    bind(routes.ops, operationalView, ({ userId }, { includeJobs }) =>
      activity(snapshot(), userId, includeJobs, now)),
    bind(routes.retryCopyDispatch, retryCopyDispatch, () => ({ retryStopped: id => retryStopped(retry, id) })),
    bind(routes.refresh, refreshLibrary, () => bindLibraryRefresh(refresh)),
  ];
}
