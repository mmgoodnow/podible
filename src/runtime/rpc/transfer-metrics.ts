import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { settings } from "../persistence/accounts";
import { assets, catalog } from "../persistence/books";
import { movies, tv } from "../persistence/video";
import { transferMetrics } from "../persistence/transfers";
import { libraryInventory, publishedCounts, transferStatus } from "../../application/transfer-metrics";
import { readLibraryInventory, type LibraryInventory } from "../../media/library-inventory";
import { defaultSettings } from "@podible/application/settings";
import { transferMetricsRouter } from "../../rpc/transfer-metrics-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore) {
  const config = settings(db);
  const metrics = transferMetrics(db, jobs);
  const inventory = {
    getSettings: () => config.readSettings() ?? defaultSettings(),
    catalog: methods(catalog(db, jobs), "listAllBooks"),
    assets: methods(assets(db, jobs), "editions", "getAssetFiles"),
    movies: methods(movies(db), "targets", "version"),
    tv: methods(tv(db), "targets", "activeEpisodes", "version", "episode"),
  };
  const { routes } = transferMetricsRouter;
  return [
    bind(routes.published, publishedCounts, () => ({
      published() {
        const { books, ebooks, audiobooks, movies, shows, seasons, episodes } = metrics.publishedCounts();
        return { books, ebooks, audiobooks, movies, shows, seasons, episodes };
      },
    })),
    bind(routes.status, transferStatus, () => ({ savedMetrics: window => metrics.status(window) })),
    bind(routes.library, libraryInventory<LibraryInventory>, () => ({
      measurePublished: () => readLibraryInventory(inventory),
    })),
  ];
}
