import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { defaultSettings, resolveLibraryStorage } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { listIndexers, readSettings, updateSettings } from "../../application/settings";
import { indexerDiscoveryStatus } from "../../media/indexer-discovery";
import { settingsRouter } from "../../rpc/settings-router";
import { bindPrivate } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db, jobs.writeFence(db));
  const routes = settingsRouter.routes;
  const currentSettings = () => config.readSettings() ?? defaultSettings();
  return [
    bindPrivate(routes.indexers, listIndexers, () => ({
      dependencies: { discover: () => indexerDiscoveryStatus(currentSettings()) },
      input: {},
      present: result => result,
    })),
    bindPrivate(routes.get, readSettings, () => {
      let response: AppSettings;
      return {
        dependencies: { readForResponse() { response = currentSettings(); } },
        input: {},
        present: () => response,
      };
    }),
    bindPrivate(routes.update, updateSettings, (_, { settings }) => {
      let response: AppSettings;
      const { notifications } = settings;
      return {
        input: {
          storageRoot: settings.storageRoot, delivery: notifications.delivery,
          lifecycleEnabled: notifications.pushover.lifecycleEnabled, emailProvided: notifications.email !== undefined,
        },
        dependencies: {
          replace(decide) {
            response = jobs.transaction(() => {
              const current = currentSettings();
              const change = decide({
                storageRoot: current.storageRoot, delivery: current.notifications.delivery,
                lifecycleEnabled: current.notifications.pushover.lifecycleEnabled,
              }, () => config.hasLibraryStorageHistory());
              return config.updateSettings(resolveLibraryStorage({
                ...settings, storageRoot: change.storageRoot, libraryRoot: current.libraryRoot,
                notifications: {
                  delivery: change.delivery,
                  email: change.keepEmail ? current.notifications.email : notifications.email!,
                  pushover: { ...notifications.pushover, lifecycleEnabled: change.lifecycleEnabled },
                },
                movies: { ...settings.movies, managedRoot: current.movies.managedRoot, plexViewPath: current.movies.plexViewPath },
                tv: { ...settings.tv, managedRoot: current.tv.managedRoot, plexViewPath: current.tv.plexViewPath },
              }));
            });
          },
        },
        present: () => response,
      };
    }),
  ];
}
