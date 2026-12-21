import { planImport, planSearch } from "../../application/agent";
import { selectManualImportPaths, selectSearchCandidates } from "../../library/agents";
import type { BookCatalog } from "../../library/book-catalog";
import { inspectImportPath } from "../../library/importer";
import { runSearch } from "../../library/service";
import { agentRouter } from "../../rpc/agent-router";
import { bindPrivate, type RpcServices } from "./binding";

type SearchRuntime = NonNullable<Parameters<typeof selectSearchCandidates>[2]>;
type Sources = { getSettings(): Parameters<typeof runSearch>[0] } & NonNullable<SearchRuntime["repo"]> & {
  catalog: Pick<BookCatalog, "getBookRow">;
};

export function bindings(store: Sources, _services: RpcServices) {
  const bookFor = (bookId?: number) => () => {
    const row = bookId === undefined ? null : store.catalog.getBookRow(bookId);
    return row && { id: row.id, title: row.title, author: row.author };
  };
  return [
    bindPrivate(agentRouter.routes.search.routes.plan, planSearch, (_, { rejectedUrls, bookId, forceAgent, priorFailure, media, query }) => {
      let results: Awaited<ReturnType<typeof runSearch>>;
      let decision: Awaited<ReturnType<typeof selectSearchCandidates>>;
      return {
        input: { bookId, forceAgent, priorFailure, media, query },
        dependencies: {
          book: bookFor(bookId),
          async search(request) {
            results = await runSearch(store.getSettings(), request);
            return results.length;
          },
          async select({ forceAgent, priorFailure, book }) {
            const settings = store.getSettings();
            decision = await selectSearchCandidates(settings, {
              query, media, results,
              editionPreference: settings.agents.editionPreference,
              rejectedUrls: rejectedUrls ?? [], forceAgent, priorFailure, book,
            }, { repo: store });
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
        select: options => selectManualImportPaths(store.getSettings(), options),
      },
      present: result => result,
    })),
  ];
}
