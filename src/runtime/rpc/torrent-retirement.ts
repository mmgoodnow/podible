import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { bookTorrents, testRequests } from "../persistence/books";
import { registrations, retention } from "../persistence/lifecycle";
import { readStewardshipInventory, readStewardshipTitles, readTorrentRetirementConsumers } from "../persistence/queries";
import { crossSeed, reuse } from "../persistence/transfers";
import { movies, tv } from "../persistence/video";
import type { output } from "zod";
import { previewRetirement, retirementIntent } from "../../application/torrent-retirement";
import { TorrentRetirement, type TorrentRetirementAdapters } from "../../media/torrent-retirement";
import { createOrphanRetirementFence } from "../../media/torrent-retirement-admission";
import type { RetirementIntentView, retirementPreviewSchema } from "../../media/torrent-retirement-types";
import { torrentRetirementRouter } from "../../rpc/torrent-retirement-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore, adapters: TorrentRetirementAdapters = {}) {
  const config = settings(db);
  const books = bookTorrents(db);
  const history = testRequests(db, jobs);
  const journal = registrations(db, jobs.writeFence(db));
  const presence = retention(db);
  const seeds = crossSeed(db);
  const film = movies(db);
  const shows = tv(db);
  const inventory = {
    transaction: jobs.transaction.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    readSettings: config.readSettings.bind(config),
    getJsonState: config.getJsonState.bind(config),
    readTorrentRetirementConsumers: readTorrentRetirementConsumers(db),
    readStewardshipInventory: readStewardshipInventory(db),
    readStewardshipTitles: readStewardshipTitles(db),
    reuseTorrent: reuse(db, jobs).reuseTorrent,
    registrations: {
      state: journal.state.bind(journal),
      claim: journal.claim.bind(journal),
      finish: journal.finish.bind(journal),
      review: journal.review.bind(journal),
      intent: journal.intent.bind(journal),
      pendingIntents: journal.pendingIntents.bind(journal),
      bindingOperation: journal.bindingOperation.bind(journal),
      plan: journal.plan.bind(journal),
      advance: journal.advance.bind(journal),
    },
    bookTorrents: { get: books.get.bind(books) },
    testRequests: { historicalLinks: history.historicalLinks.bind(history) },
    movies: { torrent: film.torrent.bind(film) },
    tv: {
      packRetirementNomination: shows.packRetirementNomination.bind(shows),
      target: shows.target.bind(shows),
      publicationAcquisitionId: shows.publicationAcquisitionId.bind(shows),
      requestById: shows.requestById.bind(shows),
      wantedEpisodeIds: shows.wantedEpisodeIds.bind(shows),
      entry: shows.entry.bind(shows),
      activeEpisodes: shows.activeEpisodes.bind(shows),
      version: shows.version.bind(shows),
      acquisition: shows.acquisition.bind(shows),
      downloadBindings: shows.downloadBindings.bind(shows),
      versionDownloads: shows.versionDownloads.bind(shows),
    },
    retention: { get: presence.get.bind(presence) },
    crossSeed: { registrationOwner: seeds.registrationOwner.bind(seeds) },
  };
  const service = new TorrentRetirement(inventory, {
    ...adapters,
    fence: adapters.fence ?? createOrphanRetirementFence(inventory, {
      globalMaintenanceHeld: () => false, readIdentityDigest: adapters.readIdentityDigest,
    }),
  });
  const { routes } = torrentRetirementRouter;
  return [
    bind(routes.preview, previewRetirement<output<typeof retirementPreviewSchema>>, () => ({
      reviewOrphans: page => service.preview(page),
    })),
    bind(routes.get, retirementIntent<RetirementIntentView>, () => ({
      findIntent: id => service.get(id),
    })),
  ];
}
