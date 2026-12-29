import type { LibraryStore } from "../db/library-store";
import type { Database } from "bun:sqlite";
import { dbSql, typedAll } from "@podible/database";
import type { DownloadView, JobRow, JobStatus } from "../app-types";
import { hasOpenBookAcquisition } from "../db/lifecycle/demand";
import { bookDownloads } from "../db/lifecycle/book-attempts";

type WorkStatus = { getJobStatuses(ids: number[]): ReadonlyMap<number, JobStatus> };
type DownloadJobs = Pick<LibraryStore, "activeBookDownloads"> & { getJobs(ids: number[]): ReadonlyMap<number, Pick<JobRow, "status" | "error">> };
type DownloadList = { listDownloads(jobId?: number, contributionId?: number): readonly DownloadView[] };
type DownloadRetry = {
  transaction(retry: () => JobRow | null): JobRow | null;
  getDownload(jobId?: number, contributionId?: number): DownloadView | null;
  getJob(jobId: number): JobRow | null;
  acquisitionParts: { destination(job: JobRow, part: number): { contributionId: number } | null };
  retry(jobId: number): JobRow;
};

export function hasBookWork(db: Database, jobs: WorkStatus, bookId: number, downloadsOnly = false) {
  if (hasOpenBookAcquisition(db,bookId)) return true;
  const rows = typedAll(db, dbSql.selectFrom("operations").select(["receipt as id", "kind as type"]).where("book_id", "=", bookId));
  const statuses = jobs.getJobStatuses(rows.map(row => row.id));
  return rows.some(({ id, type }) => {
    const status = statuses.get(id);
    return (status === "queued" || status === "running") &&
      (!downloadsOnly || ["acquisition", "local_files", "reconcile"].includes(type));
  });
}

export function listDownloads(db: Database, store: DownloadJobs, jobId?: number, contributionId?: number): DownloadView[] {
  const rows = bookDownloads(db, jobId, contributionId);
  if (contributionId === undefined) {
    const parts = new Map<number,number>();
    for (const {job_id,release_id,book_id,media_type,info_hash,registration_id} of
      store.activeBookDownloads(jobId === undefined ? undefined : [jobId])) {
      const part = parts.get(job_id) ?? 0;
      parts.set(job_id,part+1);
      rows.push({job_id,release_id,book_id,media_type,info_hash,registration_id,
        contribution_id:null,part,stage:"run",job_type:"acquisition",current:1,release_status:"downloading",release_error:null});
    }
    rows.sort((a,b)=>b.job_id-a.job_id || a.part-b.part);
  }
  const jobs = store.getJobs(rows.map(row => row.job_id));
  return rows.map(row => {
    const job = jobs.get(row.job_id)!;
    return { ...row, current: !!row.current, job_status: job.status, job_error: job.error };
  });
}

export function getDownload(store: DownloadList, jobId?: number, contributionId?: number) {
  if (jobId === undefined && contributionId === undefined) return null;
  const rows = store.listDownloads(jobId, contributionId);
  return rows.length === 1 ? rows[0]! : null;
}

export function retryDownload(store: DownloadRetry,
  jobId?: number, contributionId?: number) {
  return store.transaction(() => {
    const row = store.getDownload(jobId, contributionId);
    if (!row?.current || row.contribution_id === null || row.release_status === "imported") return null;
    const job = store.getJob(row.job_id)!;
    if (store.acquisitionParts.destination(job, row.part)?.contributionId !== row.contribution_id) return null;
    return store.retry(job.id);
  });
}
