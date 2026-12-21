import type { DownloadView } from "../app-types";
import { ApplicationError } from "./error";
import { enrichDownload } from "./progress";

type Download = { row: DownloadView; inspect: Parameters<typeof enrichDownload>[1] };

export async function listDownloads(d: { downloads(): Download[] }) {
  const downloads = await Promise.all(d.downloads().map(({ row, inspect }) => enrichDownload(row, inspect)));
  return { downloads };
}

export function getDownload(d: { selected(): Download | null }, { jobId }: { jobId?: number }) {
  const download = d.selected();
  if (!download) throw new ApplicationError(-32000, "Download not found", { error: "not_found", jobId });
  return enrichDownload(download.row, download.inspect);
}

export function retryDownload(d: { retryCurrentOwner(): boolean }) {
  if (!d.retryCurrentOwner()) throw new ApplicationError(-32602, "Select a current download contribution");
}
