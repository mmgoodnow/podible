import { writerDestination } from "../../db/lifecycle/writer-destinations";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { BookAssets } from "../../library/book-assets";
import { BookCatalog } from "../../library/book-catalog";
import { BookReleases } from "../../library/book-releases";
import { ChapterStore } from "../../library/chapter-store";
import { getDownload, hasBookWork, listDownloads, retryDownload } from "../../library/download-queries";
import { BookTorrentsRepo } from "../../media/book-torrents";
import { TestRequests } from "../../media/test-requests";
import { identity } from "./accounts";
import { operations } from "./operations";
import { retention } from "./lifecycle";

export function bookReleases(db: Database, beforeWrite: () => void = () => {}) {
  return new BookReleases(db, beforeWrite);
}

export function bookTorrents(db: Database, beforeWrite?: () => void) {
  return new BookTorrentsRepo(db, beforeWrite);
}

export function chapters(db: Database, beforeWrite: () => void = () => {}) {
  return new ChapterStore(db, beforeWrite);
}

export function assets(db: Database, jobs: LibraryStore) {
  return new BookAssets(db, jobs.writeFence(db));
}

export function catalog(db: Database, jobs: LibraryStore) {
  const guard = jobs.writeFence(db);
  const runs = operations(db, guard);
  return new BookCatalog(db, guard, bookReleases(db, guard), assets(db, jobs), identity(db, guard),
    id => hasBookWork(db, jobs, id, true), runs.retireBookJobs.bind(runs), jobs, retention(db, guard));
}

export function testRequests(db: Database, jobs: LibraryStore) {
  return new TestRequests(db, id => hasBookWork(db, jobs, id), jobs.writeFence(db));
}

export function downloads(db: Database, jobs: LibraryStore) {
  jobs.writeFence(db);
  const list = listDownloads.bind(null, db, jobs);
  const get = getDownload.bind(null, { listDownloads: list });
  const retry = retryDownload.bind(null, {
    transaction: jobs.transaction.bind(jobs),
    getDownload: get,
    getJob: jobs.getJob.bind(jobs),
    destination: writerDestination.bind(null, db),
    retry: jobs.retry.bind(jobs),
  });
  return { listDownloads: list, getDownload: get, retryDownload: retry };
}
