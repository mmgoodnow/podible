import { claimOperation } from "../fixtures/operation-row";
import { expect, test } from "bun:test";
import { join } from "node:path";
import { readFile, rename, writeFile } from "node:fs/promises";
import { fixture } from "../fixtures/pressure";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { writeBookRelease } from "../../src/db/lifecycle/book-attempts";
import { scenario } from "./lifecycle-library";
import { credit, exercise, offer } from "./lifecycle-book-upgrade";
import { worker } from "./lifecycle-probes";

test("A local selection survives restart, publishes the chosen bytes and creates no transfer", async () => {
  await using f = await fixture();
  const app = await scenario(f, "manual-selection");
  await app.present([]);
  await app.tones(2);
  const bookId = f.repo.catalog.createBook({ title: "Low Tide", author: "Reed", addedByUserId: f.user.id }).id;
  const path = join(f.root, "books", "part2.m4b");
  await rename(join(f.root,"part2.m4b"),path);
  const { jobId, release } = await app.rpc("import.manual", { bookId, mediaType: "audio", path: f.root, selectedPaths: [path] });
  expect(f.repo.jobs.getJob(jobId)?.type).toBe("local_files");
  await app.run();
  expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
  expect(f.repo.bookReleases.get(release.id)?.status).toBe("imported");
  const playback = (await app.rpc("library.get", {bookId})).book.playback.audio;
  expect(playback.streamUrl).toBeString();
  expect(await app.download(playback.streamUrl)).toEqual(await readFile(path));
  expect(app.sql("SELECT id FROM lifecycle_transfers")).toEqual([]);
  await app.run();
  expect(f.repo.assets.listAssetsByBook(bookId)).toHaveLength(1);
}, 30000);

test("A changed local file cannot be adopted after verification", async () => {
  await using f = await fixture();
  const app = await scenario(f, "manual-selection-changed");
  await app.present([]);
  await app.tones(1);
  const bookId = f.repo.catalog.createBook({title:"Low Tide",author:"Reed"}).id;
  const path = join(f.root, "part1.m4b");
  await app.rpc("import.manual", {bookId,mediaType:"audio",path});
  await writeFile(path, "changed");
  await expect(worker(f.root, "finish")).rejects.toThrow(/local book files changed/i);
  expect(app.active()).toEqual([]);
  expect(f.repo.assets.listAssetsByBook(bookId)).toEqual([]);
}, 30000);

test("A wrong-file report requires the caller's live demand and repairs an equal-quality copy", () =>
  exercise("repair-wrong-book", async ({app, id, item, unchanged, active, original, baseline}, f) => {
    const originalTransfers = app.sql("SELECT id FROM lifecycle_transfers");
    const asset = f.repo.assets.editions(id).audio!.containers[0]!;
    const report = {bookId:id,mediaType:"audio",releaseId:asset.source_release_id,manifestationId:asset.manifestation_id};
    await expect(app.rpc("library.reportImportIssue", report, 1)).rejects.toThrow();
    await expect(app.rpc("library.reportImportIssue", {...report,releaseId:99999})).rejects.toThrow();
    expect(app.sql("SELECT id FROM lifecycle_acquisitions WHERE reason='recovery'")).toEqual([]);
    await unchanged();
    const {jobId} = await app.rpc("library.reportImportIssue", {bookId:id,mediaType:"audio"});
    expect(await app.rpc("library.reportImportIssue", report)).toMatchObject({
      jobId,action:"wrong_file_review_queued",releaseId:asset.source_release_id,deletedAssetCount:0,deletedAssetFileCount:0,
    });
    expect(app.sql("SELECT id FROM lifecycle_engine_events WHERE event->>'$.kind'='defect'")).toHaveLength(1);
    expect(f.repo.jobs.getJob(jobId)?.type).toBe("acquisition");
    await unchanged();
    await app.present([offer(credit, "m4b", "part1.m4b"),offer(credit, "m4b", "part2.m4b")]);
    await app.run();
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(active()).toHaveLength(1);
    expect(active()[0]!.version).not.toBe(original.version);
    expect(app.active()).toContain(item);
    expect(app.count("accepted")).toBe(baseline.accepted + 1);
    const playback = (await app.rpc("library.get", {bookId:id})).book.playback.audio;
    expect(await app.download(playback.streamUrl)).toEqual(await readFile(join(f.root,"part2.m4b")));
    const transfers = app.sql("SELECT id FROM lifecycle_transfers");
    expect(transfers).toHaveLength(originalTransfers.length + 1);
    expect(transfers).toEqual(expect.arrayContaining(originalTransfers));
    await expect(app.rpc("library.reportImportIssue", report)).rejects.toThrow();
  }, {original:[offer(credit,"m4b","part1.m4b")]}), 45000);

test("Reconciliation reports ownerless downloads and wakes the right acquisition without inventing one", async () => {
  await using f = await fixture();
  const app = await scenario(f, "reconcile-download");
  await app.present([]);
  const { repo, db } = f;
  const orphanBook = repo.catalog.createBook({title:"Orphan",author:"Reed"});
  const path = join(f.root, "book.epub");
  const bytes = await readFile(path);
  const orphan = repo.bookReleases.create({bookId:orphanBook.id, title:"Orphan", provider:"Fixture",
    mediaType:"ebook", status:"downloaded", url:path, infoHash:"a".repeat(40)});
  const bookId = repo.catalog.createBook({title:"Low Tide",author:"Reed",addedByUserId:f.user.id}).id;
  const {primary} = repo.jobs.admit({kind:"book",bookId,formats:["ebook"]});
  const owner = primary!.acquisition.id;
  writeBookRelease(db, () => {}, attempts => attempts.create({
    book_id:bookId, title:"Low Tide", provider:"Fixture", provider_guid:null, media_type:"ebook",
    info_hash:"b".repeat(40), url:"", size_bytes:bytes.length,
  }, "downloaded", new Date().toISOString(), "initial", owner));
  const run = "acquisition:" + owner;
  const claim = claimOperation(repo.operations, acquisitionWork.kind, { ...acquisitionWork, id: run })!;
  const later = Date.now() + 3_600_000;
  repo.operations.advance(claim, () => ({to:"waiting", stage:"run", deadline:later}));
  const before = app.sql("SELECT id FROM lifecycle_acquisitions ORDER BY id");
  await app.rpc("import.reconcile", {});
  await expect(worker(f.root, "one-turn")).rejects.toThrow(/has no active acquisition/);
  expect(repo.operations.get(run)!.due_ms).toBeLessThan(later);
  expect(app.sql("SELECT id FROM lifecycle_acquisitions ORDER BY id")).toEqual(before);
  expect(repo.bookReleases.get(orphan.id)?.status).toBe("downloaded");
  expect(await readFile(path)).toEqual(bytes);
  expect(app.active()).toEqual([]);
}, 30000);
