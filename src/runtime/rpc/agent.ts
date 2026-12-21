import type { Database } from "bun:sqlite";
import { defaultSettings } from "@podible/application/settings";
import type { JobStore } from "../../db/job-store";
import { settings as configuration } from "../persistence/accounts";
import { catalog, assets, bookReleases } from "../persistence/books";
import { planImport, planSearch } from "../../application/agent";
import { selectManualImportPaths, selectSearchCandidates } from "../../library/agents";
import { metainfoCache } from "./book-inputs";
import { inspectImportPath } from "../../library/importer";
import { runSearch } from "../../library/service";
import { agentRouter } from "../../rpc/agent-router";
import { bindPrivate } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const books = catalog(db, jobs);
  const config = configuration(db);
  const files = assets(db, jobs);
  const releases = bookReleases(db);
  const inspection = {
    ...metainfoCache(db, jobs),
    assets: { listManifestationsByBook: files.listManifestationsByBook.bind(files) },
    bookReleases: { forBook: releases.forBook.bind(releases) },
  };
  const bookFor = (bookId?: number) => () => {
    const row = bookId === undefined ? null : books.getBookRow(bookId);
    return row && { id: row.id, title: row.title, author: row.author };
  };
  return [
    bindPrivate(agentRouter.routes.search.routes.plan, planSearch, (_, { rejectedUrls, bookId, forceAgent, priorFailure, media, query }) => {
      let snapshot: ReturnType<typeof defaultSettings> | undefined;
      const current = () => snapshot ??= config.readSettings() ?? defaultSettings();
      let results: Awaited<ReturnType<typeof runSearch>>;
      let decision: Awaited<ReturnType<typeof selectSearchCandidates>>;
      return {
        input: { bookId, forceAgent, priorFailure, media, query },
        dependencies: {
          book: bookFor(bookId),
          async search(request) {
            results = await runSearch(current(), request);
            return results.length;
          },
          async select({ forceAgent, priorFailure, book }) {
            const settings = current();
            decision = await selectSearchCandidates(settings, {
              query, media, results,
              editionPreference: settings.agents.editionPreference,
              rejectedUrls: rejectedUrls ?? [], forceAgent, priorFailure, book,
            }, { repo: inspection });
          },
        },
        present: ({ resultCount }) => ({ resultCount, decision }),
      };
    }),
    bindPrivate(agentRouter.routes.import.routes.plan, planImport, (_, { bookId, mediaType, path, forceAgent, priorFailure }) => ({
      input: { bookId, mediaType, path, forceAgent, priorFailure },
      dependencies: {
        book: bookFor(bookId),
        inspect: source => inspectImportPath(source),
        select: options => selectManualImportPaths(config.readSettings() ?? defaultSettings(), options),
      },
      present: result => result,
    })),
  ];
}
