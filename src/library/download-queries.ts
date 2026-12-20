import type { Database } from "bun:sqlite";
import { dbSql, typedAll } from "@podible/database";
import type { DownloadView } from "../app-types";
import { bookDownloads } from "../db/lifecycle/book-attempts";
import type { Access } from "../runtime/store-ports";

export function hasBookWork(db: Database, jobs: Access<"getJobStatuses">, bookId: number, downloadsOnly = false) {
  const rows = typedAll(db, dbSql.selectFrom("jobs").select(["id", "type"]).where("book_id", "=", bookId));
  const statuses = jobs.getJobStatuses(rows.map(row => row.id));
  return rows.some(({ id, type }) => {
    const status = statuses.get(id);
    return (status === "queued" || status === "running") &&
      (!downloadsOnly || ["acquire", "download", "import", "reconcile"].includes(type));
  });
}

export function listDownloads(db: Database, store: Access<"getJobs">, jobId?: number, contributionId?: number): DownloadView[] {
  const rows = bookDownloads(db, jobId, contributionId);
  const jobs = store.getJobs(rows.map(row => row.job_id));
  return rows.map(row => {
    const job = jobs.get(row.job_id)!;
    return { ...row, current: !!row.current, job_status: job.status, job_error: job.error };
  });
}

export function getDownload(store: Access<"listDownloads">, jobId?: number, contributionId?: number) {
  if (jobId === undefined && contributionId === undefined) return null;
  const rows = store.listDownloads(jobId, contributionId);
  return rows.length === 1 ? rows[0]! : null;
}

export function retryDownload(store: Access<"transaction" | "getDownload" | "getJob" | "acquisitionParts" | "retryJob">,
  jobId?: number, contributionId?: number) {
  return store.transaction(() => {
    const row = store.getDownload(jobId, contributionId);
    if (!row?.current || row.release_status === "imported") return null;
    const job = store.getJob(row.job_id)!;
    if (store.acquisitionParts.destination(job, row.part)?.contributionId !== row.contribution_id) return null;
    return store.retryJob(job.id);
  });
}
