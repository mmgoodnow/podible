import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { catalog, bookReleases } from "../persistence/books";
import { inspectImport, manualImport, reconcileImports } from "../../application/import";
import { inspectImportPath, manualBookSource, manualSourceHash } from "../../library/importer";
import { importRouter } from "../../rpc/import-router";
import { bindFields } from "./binding";

export function bindings(db: Database, jobs: JobStore) {
  const books = catalog(db, jobs);
  const releases = bookReleases(db, jobs.writeFence(db));
  const { routes } = importRouter;
  return [
    bindFields(routes.reconcile, reconcileImports, [], () => ({
      enqueueReconciliation: () => jobs.createJob({ type: "reconcile" }).id,
    })),
    bindFields(routes.inspect, inspectImport, ["path"], () => ({
      inspect: source => inspectImportPath(source),
    })),
    bindFields(routes.manual, manualImport, ["bookId", "mediaType", "path", "selectedPaths", "title"], (_, { bookId, mediaType }) => {
      // Keep the proof private and pair it with exactly the files verified for this request.
      let verified: Awaited<ReturnType<typeof manualBookSource>> | undefined;
      return {
        bookExists: () => Boolean(books.getBookRow(bookId)),
        async verifyFiles(source, paths) {
          verified = await manualBookSource(source, mediaType, paths);
        },
        enqueueVerified(title, localKey) {
          const local = verified;
          if (!local) throw new Error("Missing verified manual import");
          const infoHash = manualSourceHash(bookId, mediaType, localKey, local);
          return jobs.transaction(() => {
            const release = releases.create({
              bookId, provider: "manual", providerGuid: null, title, mediaType, infoHash,
              sizeBytes: null, url: local.basePath, status: "downloaded", reason: "manual",
            });
            const job = jobs.createJob({
              type: "import", bookId, releaseId: release.id, payload: { ...local, localKey, infoHash },
            });
            return { release, jobId: job.id };
          });
        },
      };
    }),
  ];
}
