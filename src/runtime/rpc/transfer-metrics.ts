import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { assets, catalog } from "../persistence/books";
import { movies, tv } from "../persistence/video";
import { transferMetrics } from "../persistence/transfers";
import { libraryInventory, publishedCounts, transferStatus } from "../../application/transfer-metrics";
import { readLibraryInventory, type LibraryInventory } from "../../media/library-inventory";
import { defaultSettings } from "@podible/application/settings";
import { transferMetricsRouter } from "../../rpc/transfer-metrics-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db);
  const files = assets(db, jobs);
  const books = catalog(db, jobs);
  const film = movies(db);
  const shows = tv(db);
  const metrics = transferMetrics(db, jobs);
  const inventory = {
    getSettings: () => config.readSettings() ?? defaultSettings(),
    catalog: { listAllBooks: books.listAllBooks.bind(books) },
    assets: { editions: files.editions.bind(files), getAssetFiles: files.getAssetFiles.bind(files) },
    movies: { targets: film.targets.bind(film), version: film.version.bind(film) },
    tv: {
      targets: shows.targets.bind(shows),
      activeEpisodes: shows.activeEpisodes.bind(shows),
      version: shows.version.bind(shows),
      episode: shows.episode.bind(shows),
    },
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
