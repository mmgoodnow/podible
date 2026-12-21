import { searchReleases, snatchGroup, snatchRelease } from "../../application/search";
import { runSearch } from "../../library/service";
import { queueBookSelection } from "../../media/book-selection";
import { searchRouter, snatchRouter } from "../../rpc/search-router";
import { bindPrivate, type RpcServices } from "./binding";

type Sources = { getSettings(): Parameters<typeof runSearch>[0] } & Parameters<typeof queueBookSelection>[0];

export function bindings(store: Sources, _services: RpcServices) {
  return [
    bindPrivate(searchRouter.routes.run, searchReleases, (_, { query, media }) => {
      // Raw provider payloads and download URLs belong to the admin response only.
      let results: Awaited<ReturnType<typeof runSearch>>;
      return {
        input: { query, media },
        dependencies: {
          async search(request) {
            results = await runSearch(store.getSettings(), request);
          },
        },
        present: () => ({ results }),
      };
    }),
    bindPrivate(snatchRouter.routes.create, snatchRelease, (_, part) => {
      const { bookId, mediaType, manifestationId, sequenceInManifestation } = part;
      return {
        input: { manifestationId, sequenceInManifestation },
        dependencies: {
          enqueuePart: destination => queueBookSelection(store, {
            bookId, mediaType, manifestationId: destination.manifestationId,
            sequenceInManifestation: destination.sequenceInManifestation, parts: [part],
          }),
        },
        present: result => result,
      };
    }),
    bindPrivate(snatchRouter.routes.createGroup, snatchGroup, (_, { bookId, mediaType, manifestation, releases }) => ({
      input: { manifestation },
      dependencies: {
        enqueueGroup: edition => queueBookSelection(store, {
          bookId, mediaType, manifestation: { label: edition.label, editionNote: edition.editionNote }, parts: releases,
        }),
      },
      present: result => result,
    })),
  ];
}
