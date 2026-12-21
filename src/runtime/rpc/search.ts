import { selectionWrites } from "./book-inputs";
import { defaultSettings } from "@podible/application/settings";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { searchReleases, snatchGroup, snatchRelease } from "../../application/search";
import { runSearch } from "../../library/service";
import { queueBookSelection } from "../../media/book-selection";
import { searchRouter, snatchRouter } from "../../rpc/search-router";
import { bindPrivate } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const config = settings(db);
  const selection = selectionWrites(db, jobs);
  return [
    bindPrivate(searchRouter.routes.run, searchReleases, (_, { query, media }) => {
      // Raw provider payloads and download URLs belong to the admin response only.
      let results: Awaited<ReturnType<typeof runSearch>>;
      return {
        input: { query, media },
        dependencies: {
          async search(request) {
            results = await runSearch(config.readSettings() ?? defaultSettings(), request);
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
          enqueuePart: destination => queueBookSelection(selection, {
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
        enqueueGroup: edition => queueBookSelection(selection, {
          bookId, mediaType, manifestation: { label: edition.label, editionNote: edition.editionNote }, parts: releases,
        }),
      },
      present: result => result,
    })),
  ];
}
