import { operationRow } from "../fixtures/operation-row";
import { forJobCreation } from "../fixtures/inputs";
import { processLocalFiles } from "../../src/application/import";
import { importRouter } from "../../src/rpc/import-router";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, setSystemTime } from "bun:test";
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { processScreenIssueDiagnosisJob, queueScreenIssueDiagnosis } from "../../src/issues/diagnosis-job";
import { computeManifestationFingerprint } from "../../src/library/chapter-analysis";
import { processCoverGenerationJob } from "../../src/library/cover-generation";
import { CURRENT_OPENLIBRARY_METADATA_VERSION } from "../../src/library/hydration";
import { runEffectId } from "../../src/runtime/execution-effects";
import { advanceChapters } from "../../src/worker/chapter-operation";
import { processFullLibraryRefreshJob, processReconcileJob } from "../../src/worker/maintenance";
import { processMetadataHydrationJob } from "../../src/worker/metadata-hydration";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixture, fn, methods, type Sweep } from "./application-worker-probe";

async function observeFiles(sweep: Sweep) {
  using f = fixture();
  const {repo} = f;
  for (const kind of ["movie_reconcile", "tv_reconcile"] as const) {
    mkdirSync(kind === "movie_reconcile" ? f.settings.movies.managedRoot : f.settings.tv.managedRoot);
    await sweep.run(f, {kind, id:repo.jobs.schedule({type:kind}).id, operation:"view-scan", grants:{observe:fn}});
  }
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
  const book = repo.catalog.createBook({title:"Verified book",author:"Reader"});
  mkdirSync(f.settings.libraryRoot,{recursive:true});
  const path = join(f.settings.libraryRoot, "original.pdf");
  writeFileSync(path, "%PDF-1.4\nA verified edition.");
  const {jobId} = await rpcContext(repo,rpcToken(repo,user.id)).execute(importRouter.routes.manual,
    {bookId:book.id,mediaType:"ebook",path}, "import.manual");
  await sweep.run(f, {
    kind:"local_files", id:jobId, operation:processLocalFiles, grants:{importVerified:fn},
  });
  expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
}

export async function libraryJobs(sweep: Sweep) {
  await observeFiles(sweep);
  using f = fixture();
  const { repo, settings: { libraryRoot }, host } = f;
  mkdirSync(libraryRoot);
  const storage = { catalog: { listAllBooks: fn }, assets: methods("listAssetsByBook", "getAssetFiles", "relocateAssetFile") };
  const logs: string[] = [];
  host.onLog = message => logs.push(message);
  const hydration = repo.jobs.schedule({ type: "metadata_hydration", payload: { targetVersion: CURRENT_OPENLIBRARY_METADATA_VERSION } });
  await sweep.run(f, {
    kind: "metadata_hydration", id: hydration.id, operation: processMetadataHydrationJob,
    grants: methods("active", "onLog", "stale"), input: hydration.id,
    inspect: (d, check) => check(d.stale(), [], "hydration queue"),
  });
  expect(logs).toContain(`[metadata-hydration] job=${hydration.id} hydrated=0`);

  const { title, author, id: bookId } = repo.catalog.createBook({ title: "Novel", author: "Writer" });
  await sweep.run(f, {
    kind: "reconcile", id: repo.jobs.schedule({ type: "reconcile" }).id, operation: processReconcileJob,
    grants: { libraryRoot, active: fn, storage, downloadedWithoutAssets: fn, observeFiles: fn },
    inspect(d, check) {
      if (!("storage" in d)) throw Error("Missing adoption rights");
      check(d.storage.catalog.listAllBooks(), [{ id: bookId, title, author }], "storage catalog");
    },
  });
  await sweep.run(f, {
    kind: "full_library_refresh", id: repo.jobs.schedule({ type: "full_library_refresh" }).id,
    operation: processFullLibraryRefreshJob,
    grants: { scan: { libraryRoot, storage, ...methods("active", "tracked", "discover") }, coverCandidates: fn },
    inspect(d, check, hostile) {
      check(d.coverCandidates(), [{ enqueueIfMissing: fn }], "cover candidates");
      const existing = d.scan.discover(title, author);
      check(existing, { id: bookId, created: false, ...methods("hydrate", "setCover", "importFiles") }, "scanned book");
      if (hostile) expect(() => existing.setCover(join(f.root, "foreign"))).toThrow("Cover outside scanned book");
    },
  });
  const cover = repo.jobs.latestJobByType("cover_generation")!;
  expect(cover.book_id).toBe(bookId);
  const calls: string[] = [];
  host.coverDeps = {
    async generateImage(...args) {
      expect(args).toEqual([]);
      calls.push("generate");
      return Buffer.from("image");
    },
    async watermark(bytes) {
      calls.push("mark");
      return Buffer.concat([bytes, Buffer.from(" marked")]);
    },
  };
  const coverDir = join(libraryRoot, author, title);
  let coverPath = "";
  await sweep.run(f, {
    kind: "cover_generation", id: cover.id, operation: processCoverGenerationJob, input: cover.id,
    grants() {
      const digest = createHash("sha256").update(runEffectId(["cover", bookId])!).digest("hex").slice(0, 24);
      const publicationDirectory = join(coverDir, ".generated-covers", digest);
      coverPath = join(publicationDirectory, "cover.generated.ai.jpg");
      return { active: fn, onLog: fn, target: {
        bookId, coverDir, publicationDirectory, coverPath, rawPath: join(coverDir, `.cover-${digest}.raw.jpg`),
        markedPath: join(coverDir, `.cover-${digest}.marked.jpg`),
        ...methods("currentCover", "generateImage", "watermark", "publishIfMissing"),
      } };
    },
    inspect(d) { expect(d.target!.currentCover()).toBeNull(); },
  });
  expect(calls).toEqual(["generate", "mark"]);
  expect(repo.catalog.getBookRow(bookId)!.cover_path).toBe(coverPath);
  expect(readFileSync(coverPath, "utf8")).toBe("image marked");

  const manifestationId = repo.assets.addManifestation({ bookId, kind: "audio" }).id;
  const path = join(f.root, "audio.mp3");
  writeFileSync(path, "audio");
  repo.assets.addAsset({ bookId, manifestationId, kind: "single", mime: "audio/mpeg", totalSize: 5,
    files: [{ path, size: 5, start: 0, end: 4, durationMs: 60_000 }] });
  const chapter = repo.jobs.schedule({ type: "chapter_analysis", bookId, payload: { manifestationId } });
  const audio = repo.assets.getManifestationWithContainers(manifestationId)!;
  await sweep.run(f, {
    kind: "chapter_analysis", id: chapter.id, operation: advanceChapters,
    grants: { stage: "identify", inputs: fn, assertOperationActive: fn }, status: "ready", stage: "transcribe",
    inspect(d, check) { check(d.inputs(), { audio, text: null }, "chapter assets"); },
  });
  const cursor = repo.operations.get(operationRow(repo.db, chapter.id)!.id!)!.state_json!;
  expect(JSON.parse(cursor)).toEqual({
    v: 1, fingerprint: await computeManifestationFingerprint(audio.containers), ebook: null, transcript: null, decisions: {},
  });
}

export async function diagnosis(sweep: Sweep) {
  using f = fixture();
  const { repo } = f;
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "reader", isAdmin: false });
  repo.movies.request(user.id, fixtureMovie, f.settings.movies.qualityPolicy);
  const report = repo.screenIssues.create(user.id, {
    subject: { media: "movie", tmdbId: fixtureMovie.tmdbId }, category: "playback", description: "Playback stopped",
  }, id => queueScreenIssueDiagnosis(forJobCreation(repo), id))!;
  const evidence = { scope: "movie", category: "playback", filedFinding: "no-publication-recorded", currentFinding: "no-publication-recorded" };
  const seen: unknown[] = [];
  f.host.assessScreenIssue = async (...args) => { seen.push(args); return { focus: "publication-gap" }; };
  await sweep.run(f, {
    kind: "screen_issue_diagnosis", id: repo.jobs.latestJobByType("screen_issue_diagnosis")!.id,
    operation: processScreenIssueDiagnosisJob, grants: methods("readInput", "assertActive", "assess", "save"),
    inspect(d, check) {
      // Both independent reads stamp checkedAt. Compare the complete records at one instant.
      setSystemTime(new Date());
      try {
        check(Reflect.apply(d.readInput, { reportId: report.id + 1 }, [report.id + 1]),
          repo.screenIssues.diagnosisInput(report.id), "pinned issue");
      } finally {
        setSystemTime();
      }
    },
  });
  expect(seen).toEqual([[evidence]]);
  expect(repo.screenIssues.diagnosisInput(report.id)).toMatchObject({ saved: { focus: "publication-gap" } });
}
