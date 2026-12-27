import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import { defaultSettings } from "@podible/application/settings";
import type { LibraryStore } from "../../db/library-store";
import { settings as configuration } from "../persistence/accounts";
import { catalog, assets, bookReleases } from "../persistence/books";
import { planImport, planSearch } from "../../application/agent";
import { selectManualImportPaths, selectSearchCandidates } from "../../library/agents";
import { metainfoCache } from "./book-inputs";
import { inspectImportPath } from "../../library/importer";
import { runSearch } from "../../library/service";
import { agentRouter } from "../../rpc/agent-router";
import { bindFields, bindPrivate } from "./binding";

export function bindings(db: Database, jobs: LibraryStore) {
  const books = catalog(db, jobs);
  const config = configuration(db);
  const inspection = {
    ...metainfoCache(db, jobs),
    assets: methods(assets(db, jobs), "listManifestationsByBook"),
    bookReleases: methods(bookReleases(db), "forBook"),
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
    bindFields(agentRouter.routes.import.routes.plan, planImport, ["bookId", "mediaType", "path", "forceAgent", "priorFailure"], (_, { bookId }) => ({
      book: bookFor(bookId),
      inspect: source => inspectImportPath(source),
      select: options => selectManualImportPaths(config.readSettings() ?? defaultSettings(), options),
    })),
  ];
}
