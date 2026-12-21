import { defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { planLibraryMigration, previewLibraryMigration } from "../../application/admin-migration";
import { advanceRehearsal, prepareRehearsal, rehearsalStatus } from "../../application/admin-rehearsal";
import { operationalView } from "../../application/admin-activity";
import { confirmImport, importInventory, importReview, plexServers, retryCopyDispatch, selectServer, users } from "../../application/admin-web";
import { bindLibraryRefresh, refreshLibrary, type LibraryRefreshStore } from "../../application/library-refresh";
import { bindPlexSelection, cachedServers, labelSanitizer, machineId, publicServers, storeServers,
  type PlexSelectionStore } from "../../application/plex-selection";
import type { IdentityStore } from "../../db/identity-store";
import type { SettingsStore } from "../../db/settings-store";
import type { LibraryIntake } from "../../media/library-intake";
import { planReads, previewReads } from "../../media/library-migration";
import { bindAdvance, bindPreparation, latestRehearsal } from "../../media/library-rehearsal";
import { retryCopyDispatch as retryStopped } from "../../media/reuse-dispatch";
import { stewardshipConnection, type StewardshipConnection } from "../../media/torrent-stewardship";
import { decodePlexTokenExpiry, fetchPlexServerDevices, type PlexServerDevice } from "../../plex";
import { adminWebRouter } from "../../rpc/admin-web-router";
import type { AdminTransmissionReader } from "../admin-torrents";
import { activityReads, type ActivitySources } from "./admin-activity";
import { bind, type RpcServices } from "./binding";

export type AdminWebDependencies = {
  inventoryConnection?: StewardshipConnection;
  migrationFetcher?: typeof fetch;
  now?: () => number;
  fetchPlexServers?: (settings: AppSettings) => Promise<PlexServerDevice[]>;
  transmission?: AdminTransmissionReader | null;
};

type Sources = ActivitySources & LibraryRefreshStore & Parameters<typeof bindAdvance>[0]
  & Parameters<typeof retryStopped>[0]
  & Pick<SettingsStore, "readSettings" | "getJsonState" | "setJsonState"> & {
    settings: PlexSelectionStore;
    intake: Pick<LibraryIntake, "review" | "scan" | "confirm">;
    identity: Pick<IdentityStore, "listUsers">;
    readMigrationCoverage: Parameters<typeof planReads>[1];
  };

// Capture one private snapshot per call, lazily (after dispatch and validation).
function snapshot(sources: Pick<Sources, "readSettings">) {
  let current: AppSettings | undefined;
  return () => current ??= sources.readSettings() ?? defaultSettings();
}

export function bindings(sources: Sources, services: RpcServices, options: AdminWebDependencies = {}) {
  const routes = adminWebRouter.routes;
  const now = () => (options.now ?? Date.now)();
  const fetchServers = options.fetchPlexServers ?? fetchPlexServerDevices;
  const migration = (settings: () => AppSettings) => {
    let sanitize: ReturnType<typeof labelSanitizer> | undefined;
    return { fetcher: options.migrationFetcher, now,
      label: (value: string) => (sanitize ??= labelSanitizer(settings()))(value) };
  };
  const review = (settings: () => AppSettings) => (input: { query: string; offset: number }) =>
    sources.intake.review(input, labelSanitizer(settings()));

  return [
    bind(routes.migrationPlan, planLibraryMigration, () => {
      const settings = snapshot(sources);
      return planReads(settings, (source, ids) => sources.readMigrationCoverage(source, ids), migration(settings));
    }),
    bind(routes.migrationPreview, previewLibraryMigration, (_, { source }) => {
      const settings = snapshot(sources);
      return previewReads(settings, source, migration(settings));
    }),
    bind(routes.migrationRehearsal, rehearsalStatus, () => ({ latest: () => latestRehearsal(sources) })),
    bind(routes.prepareMigrationRehearsal, prepareRehearsal, (_, input) => {
      const settings = snapshot(sources);
      return bindPreparation(sources, settings, input, migration(settings));
    }),
    bind(routes.advanceMigrationRehearsal, advanceRehearsal, (_, { id }) => bindAdvance(sources, id)),
    bind(routes.importReview, importReview, () => ({ review: review(snapshot(sources)) })),
    bind(routes.importInventory, importInventory, (_, { transmission }) => {
      const settings = snapshot(sources);
      return {
        scan: input => sources.intake.scan(settings(), input, transmission ? options.inventoryConnection ?? stewardshipConnection({}) : null),
        review: review(settings),
      };
    }),
    bind(routes.confirmImport, confirmImport, () => ({
      confirm: input => sources.intake.confirm(input),
      review: review(snapshot(sources)),
    })),
    bind(routes.users, users, () => ({
      accounts() {
        const label = labelSanitizer(snapshot(sources)());
        return sources.identity.listUsers().map(user => ({
          id: user.id, provider: user.provider, username: label(user.username),
          displayName: user.display_name === null ? null : label(user.display_name), isAdmin: user.is_admin === 1,
          createdAt: user.created_at, updatedAt: user.updated_at,
        }));
      },
    })),
    bind(routes.plexServers, plexServers, () => {
      const settings = snapshot(sources);
      const ownerChanged = () => snapshot(sources)().auth.plex.ownerToken !== settings().auth.plex.ownerToken;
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
          const entry = cachedServers(sources, settings(), now());
          return entry && { servers: entry.servers, fetchedAtMs: entry.fetchedAtMs };
        },
        async discover() {
          const current = settings();
          const fetched = await fetchServers(current);
          if (ownerChanged()) throw new Error("Owner identity changed");
          const servers = publicServers(fetched.filter(server => server.provides.includes("server")), current);
          storeServers(sources, current, servers, now());
          return servers;
        },
      };
    }),
    bind(routes.selectPlexServer, selectServer, () => ({
      selection: () => bindPlexSelection(sources.settings, fetchServers, now),
    })),
    bind(routes.ops, operationalView, ({ userId }, { includeJobs }) =>
      activityReads(sources, snapshot(sources), userId, includeJobs, now, options.transmission, services.bookTorrentClient)),
    bind(routes.retryCopyDispatch, retryCopyDispatch, () => ({ retryStopped: id => retryStopped(sources, id) })),
    bind(routes.refresh, refreshLibrary, () => bindLibraryRefresh(sources)),
  ];
}
