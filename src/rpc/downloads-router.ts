import { bookDownloadClient } from "../media/book-torrents";

import { defineMethod, defineRouter } from "./framework";
import { downloadRpcViewSchema, emptyParamsSchema, jobRowSchema, positiveIntSchema } from "./schemas";
import { z } from "zod";
import { enrichDownload, RpcError, type RpcContext } from "./shared";
import type { Access } from "../runtime/store-ports";

type DownloadReads = Access<"listDownloads" | "getDownload"> & Parameters<typeof bookDownloadClient>[0];
export type DownloadsStores = DownloadReads & Access<"retryDownload">;

const selector = emptyParamsSchema.extend({
  jobId: positiveIntSchema.optional(),
  contributionId: positiveIntSchema.optional(),
}).refine(input => input.jobId !== undefined || input.contributionId !== undefined);

export const downloadsRouter = defineRouter({
  list: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "List download jobs with release status/progress.",
    paramsSchema: emptyParamsSchema,
    resultSchema: z.object({
      downloads: z.array(downloadRpcViewSchema),
    }),
    async handler(ctx: RpcContext<DownloadReads>) {
      const downloads = ctx.repo.listDownloads();
      const enriched = await Promise.all(downloads.map(download => enrichDownload(download,
        download.current ? bookDownloadClient(ctx.repo, ctx.bookTorrentClient, download.release_id) : null)));
      return { downloads: enriched };
    },
  }),

  get: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Get one download job with live progress if active.",
    paramsSchema: selector,
    resultSchema: downloadRpcViewSchema,
    async handler(ctx: RpcContext<DownloadReads>, params) {
      const download = ctx.repo.getDownload(params.jobId,params.contributionId);
      if (!download) {
        throw new RpcError(-32000, "Download not found", { error: "not_found", jobId: params.jobId });
      }
      const client =
          download.current
          ? bookDownloadClient(ctx.repo, ctx.bookTorrentClient, download.release_id)
          : null;
      return enrichDownload(download, client);
    },
  }),

  retry: defineMethod({
    auth: "admin",
    summary: "Retry the current owner of a download contribution.",
    paramsSchema: selector,
    resultSchema: z.object({
      job: jobRowSchema,
    }),
    async handler(ctx: RpcContext<DownloadsStores>, params) {
      const job = ctx.repo.retryDownload(params.jobId,params.contributionId);
      if (!job) throw new RpcError(-32602, "Select a current download contribution");
      return { job };
    },
  }),
});
