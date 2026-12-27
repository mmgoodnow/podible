import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { catalog } from "../persistence/books";
import type { JobRow } from "../../app-types";
import { getJob, listJobs, retryJob } from "../../application/jobs";
import type { BookCatalog } from "../../library/book-catalog";
import { parseMethodResult } from "../../rpc/framework";
import { jobsRouter } from "../../rpc/jobs-router";
import { bindPrivate } from "./binding";

// Historical download jobs are stored but not part of the RPC job vocabulary.
export function jobResult(row: JobRow) {
  const { type } = row;
  if (type === "download") return parseMethodResult(jobsRouter.routes.get, { job: row }).job;
  return { ...row, type };
}

// The wire contract includes payload_json. Sorting and enriching a job never needs its payload.
function jobPage(getBookRow: BookCatalog["getBookRow"]) {
  const rows = new Map<number, JobRow>();
  return {
    select(row: JobRow) {
      const { id, book_id } = row;
      rows.set(id, row);
      return { id, title: book_id === null ? null : () => getBookRow(book_id)?.title ?? null };
    },
    present(job: { id: number; book_title?: string | null }) {
      return { ...jobResult(rows.get(job.id)!), ...job };
    },
  };
}

export function bindings(db: Database, jobs: LibraryStore) {
  const books = catalog(db, jobs);
  const getBookRow = books.getBookRow.bind(books);
  const { routes } = jobsRouter;
  return [
    bindPrivate(routes.list, listJobs, (_, input) => {
      const page = jobPage(getBookRow);
      return {
        input,
        dependencies: { byType: kind => jobs.listJobsByType(kind).map(page.select) },
        present: jobs => ({ jobs: jobs.map(page.present) }),
      };
    }),
    bindPrivate(routes.get, getJob, (_, { jobId }) => {
      const page = jobPage(getBookRow);
      return {
        input: { jobId },
        dependencies: {
          selected() {
            const row = jobs.getJob(jobId);
            return row && page.select(row);
          },
        },
        present: job => ({ job: page.present(job) }),
      };
    }),
    bindPrivate(routes.retry, retryJob, (_, { jobId }) => {
      let job: JobRow;
      return {
        input: { jobId },
        dependencies: {
          status: () => jobs.getJobStatus(jobId),
          retry() { job = jobs.retry(jobId); },
        },
        present: () => ({ job: jobResult(job) }),
      };
    }),
  ];
}
