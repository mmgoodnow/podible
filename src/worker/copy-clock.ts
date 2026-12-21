import type { Database } from "bun:sqlite";
import { familyIdentity } from "@podible/application/formats";
import { workerRegistrations } from "../runtime/family-host";
import { runCopyDispatch } from "../media/reuse-dispatch";
import type { SeedAdmission } from "../media/seed-queue";
import { assets, catalog } from "../runtime/persistence/books";
import { operations, itemJobs } from "../runtime/persistence/jobs";
import { retention, selections } from "../runtime/persistence/lifecycle";
import { crossSeed, releaseInbox } from "../runtime/persistence/transfers";
import { movies, tv } from "../runtime/persistence/video";
import { workerJobs } from "./job-connection";

// A publication kick and the independent clock use the same durable intent.
// runCopyDispatch admits copies only inside advance on that intent's claim.
export function bindCopyDispatch(db: Database, services?: Parameters<typeof runCopyDispatch>[2]) {
  const jobs = workerJobs(db).forFamilies(workerRegistrations({itemServices:services}).map(familyIdentity));
  const ops = operations(db);
  const books = catalog(db, jobs), files = assets(db, jobs);
  const items = itemJobs(db, jobs);
  const seeds = crossSeed(db), inbox = releaseInbox(db), selected = selections(db);
  const films = movies(db), series = tv(db), policy = retention(db);
  const commands = {
    operations: { claimIndependent: ops.claimIndependent.bind(ops), advance: ops.advance.bind(ops) },
    getJobStatus: jobs.getJobStatus.bind(jobs),
    createJob({ payload, idempotencyKey, maxAttempts }: Parameters<SeedAdmission["createJob"]>[0]) {
      const { id } = jobs.createJob({ type: "torrent_reuse", payload, idempotencyKey, maxAttempts });
      return { id };
    },
    assets: { listAssetsByBook: files.listAssetsByBook.bind(files) },
    catalog: { getBookRow: books.getBookRow.bind(books) },
    movies: { target: films.target.bind(films) },
    tv: { target: series.target.bind(series) },
    retention: { get: policy.get.bind(policy) },
    releaseInbox: { entries: inbox.entries.bind(inbox) },
    selections: {
      keys: selected.keys.bind(selected), get: selected.get.bind(selected),
      copy: selected.copy.bind(selected), forSource: selected.forSource.bind(selected),
    },
    itemJobs: { family: items.family.bind(items), owned: items.owned.bind(items), seedScope: items.seedScope.bind(items) },
    crossSeed: {
      attemptsForOffer: seeds.attemptsForOffer.bind(seeds),
      optimisticRegistration: seeds.optimisticRegistration.bind(seeds),
      hasRegistration: seeds.hasRegistration.bind(seeds),
      saveReceipt: seeds.saveReceipt.bind(seeds),
      reuseOwner: seeds.reuseOwner.bind(seeds),
      seedReceipt: seeds.seedReceipt.bind(seeds),
      contentRevision: seeds.contentRevision.bind(seeds),
      receipt: seeds.receipt.bind(seeds),
      hasFiles: seeds.hasFiles.bind(seeds),
    },
  };
  return (id?: string) => runCopyDispatch(commands, id, services);
}
