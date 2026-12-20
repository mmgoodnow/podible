import path from "node:path";
import { z } from "zod";

import { inspectImportPath, manualBookSource, manualSourceHash } from "../library/importer";

import { defineMethod, defineRouter } from "./framework";
import {
  emptyParamsSchema,
  importInspectionFileSchema,
  mediaSchema,
  nonEmptyStringSchema,
  optionalStringArraySchema,
  optionalStringSchema,
  positiveIntSchema,
  releaseRowSchema,
  jobIdResultSchema,
} from "./schemas";
import { RpcError, uniqueManualInfoHash, type RpcContext } from "./shared";
import type { Access } from "../runtime/store-ports";

export type ImportStores = Access<"createJob" | "catalog" | "transaction" | "bookReleases">;

export const importRouter = defineRouter({
  reconcile: defineMethod({
    auth: "admin",
    summary: "Queue reconcile job for downloaded releases missing assets.",
    paramsSchema: emptyParamsSchema,
    resultSchema: jobIdResultSchema,
    async handler(ctx: RpcContext<ImportStores>) {
      const job = ctx.repo.createJob({ type: "reconcile" });
      return { jobId: job.id };
    },
  }),

  inspect: defineMethod({
    auth: "admin",
    readOnly: true,
    summary: "Inspect a local path and list candidate import files.",
    paramsSchema: emptyParamsSchema.extend({
      path: nonEmptyStringSchema,
    }),
    resultSchema: z.object({
      path: z.string(),
      files: z.array(importInspectionFileSchema),
    }),
    async handler(_ctx: RpcContext<ImportStores>, params) {
      return {
        path: params.path.trim(),
        files: await inspectImportPath(params.path.trim()),
      };
    },
  }),

  manual: defineMethod({
    auth: "admin",
    summary: "Queue a local book import with a fixed file selection.",
    paramsSchema: emptyParamsSchema.extend({
      bookId: positiveIntSchema,
      mediaType: mediaSchema,
      path: nonEmptyStringSchema,
      selectedPaths: optionalStringArraySchema,
      title: optionalStringSchema,
    }),
    resultSchema: z.object({
      release: releaseRowSchema,
      jobId: positiveIntSchema,
    }),
    async handler(ctx: RpcContext<ImportStores>, params) {
      const sourcePath = params.path.trim();
      const title = params.title?.trim() || path.basename(sourcePath);
      const book = ctx.repo.catalog.getBookRow(params.bookId);
      if (!book) {
        throw new RpcError(-32000, "Book not found", { error: "not_found", bookId: params.bookId });
      }

      const local = await manualBookSource(sourcePath, params.mediaType, params.selectedPaths);
      const key = uniqueManualInfoHash(book.id, params.mediaType, sourcePath);
      const infoHash = manualSourceHash(book.id, params.mediaType, key, local);
      return ctx.repo.transaction(() => {
        const release = ctx.repo.bookReleases.create({
          bookId:book.id, provider:"manual", providerGuid:null, title,
          mediaType:params.mediaType, infoHash, sizeBytes:null, url:local.basePath, status:"downloaded",
          reason:"manual",
        });
        const job = ctx.repo.createJob({
          type:"import", bookId:book.id, releaseId:release.id,
          payload:{...local, localKey:key, infoHash},
        });
        return {release,jobId:job.id};
      });
    },
  }),
});
