import type { JobRow } from "../../app-types";
import { getJob, listJobs, retryJob } from "../../application/jobs";
import type { JobStore } from "../../db/job-store";
import type { BookCatalog } from "../../library/book-catalog";
import { parseMethodResult } from "../../rpc/framework";
import { jobsRouter } from "../../rpc/jobs-router";
import { bindPrivate, type RpcServices } from "./binding";

type Sources = Pick<JobStore, "listJobsByType" | "getJob" | "getJobStatus" | "retryJob"> & {
  catalog: Pick<BookCatalog, "getBookRow">;
};

// Historical download jobs are stored but not part of the RPC job vocabulary.
export function jobResult(row: JobRow) {
  const { type } = row;
  if (type === "download") return parseMethodResult(jobsRouter.routes.get, { job: row }).job;
  return { ...row, type };
}

// The wire contract includes payload_json. Sorting and enriching a job never needs its payload.
function jobPage(catalog: Sources["catalog"]) {
  const rows = new Map<number, JobRow>();
  return {
    select(row: JobRow) {
      const { id, book_id } = row;
      rows.set(id, row);
      return { id, title: book_id === null ? null : () => catalog.getBookRow(book_id)?.title ?? null };
    },
    present(job: { id: number; book_title?: string | null }) {
      return { ...jobResult(rows.get(job.id)!), ...job };
    },
  };
}

export function bindings(source: Sources, _services: RpcServices) {
  const { routes } = jobsRouter;
  return [
    bindPrivate(routes.list, listJobs, (_, input) => {
      const page = jobPage(source.catalog);
      return {
        input,
        dependencies: { byType: kind => source.listJobsByType(kind).map(page.select) },
        present: jobs => ({ jobs: jobs.map(page.present) }),
      };
    }),
    bindPrivate(routes.get, getJob, (_, { jobId }) => {
      const page = jobPage(source.catalog);
      return {
        input: { jobId },
        dependencies: {
          selected() {
            const row = source.getJob(jobId);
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
          status: () => source.getJobStatus(jobId),
          retry() { job = source.retryJob(jobId); },
        },
        present: () => ({ job: jobResult(job) }),
      };
    }),
  ];
}
