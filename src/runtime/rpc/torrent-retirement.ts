import { engineRetirement, withdrawnRegistration } from "../persistence/engine-retirement";
import { stateReads, stewardshipReads } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { bookTorrents, testRequests } from "../persistence/books";
import { registrations, retention } from "../persistence/lifecycle";
import { readDisplacement, readTorrentRetirementConsumers } from "../persistence/queries";
import { crossSeed, reuse } from "../persistence/transfers";
import { movies, tv } from "../persistence/video";
import type { output } from "zod";
import { previewRetirement, retirementIntent } from "../../application/torrent-retirement";
import { TorrentRetirement, type TorrentRetirementAdapters } from "../../media/torrent-retirement";
import { createOrphanRetirementFence } from "../../media/torrent-retirement-admission";
import type { RetirementIntentView, retirementPreviewSchema } from "../../media/torrent-retirement-types";
import { torrentRetirementRouter } from "../../rpc/torrent-retirement-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, adapters: TorrentRetirementAdapters = {}) {
  const inventory = {
    ...methods(jobs, "transaction", "getJobStatus"),
    ...stateReads(db),
    readTorrentRetirementConsumers: readTorrentRetirementConsumers(db),
    withdrawnRegistration: withdrawnRegistration(db),
    displacement: readDisplacement(db),
    ...stewardshipReads(db),
    reuseTorrent: reuse(db, jobs).reuseTorrent,
    registrations: methods(registrations(db, jobs.writeFence(db)), "state", "claim", "finish", "review", "intent", "pendingIntents",
        "bindingOperation", "plan", "advance"),
    bookTorrents: methods(bookTorrents(db), "stewardship"),
    testRequests: methods(testRequests(db, jobs), "historicalLinks"),
    movies: methods(movies(db), "torrent"),
    tv: methods(tv(db), "target", "publicationAcquisitionId", "requestById",
        "wantedEpisodeIds", "entry", "activeEpisodes", "version", "acquisition", "downloadBindings",
        "versionDownloads", "publicationViewRows"),
    retention: methods(retention(db), "get"),
    crossSeed: methods(crossSeed(db), "registrationOwner"),
  };
  const service = new TorrentRetirement({...inventory,engineRetirement:engineRetirement(db,inventory)}, {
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
