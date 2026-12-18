import { upgradeInstallation } from "../../scripts/prepare-multipart";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { importParts } from "../fixtures/cutover/import-parts";
import { legacyWriterCommands } from "../fixtures/jobs";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { finalizeAudioEdition, queueAudioEditionRequest, readAudioEditionStatus, recordAudioEditionPart,
  stageAudioEdition } from "../../src/library/audio-editions";
import { PENDING_EDITION_SCORE } from "../../src/library/asset-selection";
import { finalizeBookUpgrade, stageBookRepair } from "../../src/library/quality-state";
import { adoptBookContent } from "../../src/library/book-storage";

function stage(repo: BooksRepo, root: string, kind: "audio" | "repair", child = false, count = 2) {
  const bookId = repo.catalog.createBook({ title: "Two volumes " + kind + randomUUID(), author: "Fixture" }).id;
  const media = kind === "audio" ? "audio" : "ebook";
  const candidateId = repo.assets.addManifestation({ bookId, kind: media,
    preferredScore: PENDING_EDITION_SCORE }).id;
  const release = (index: number) => repo.bookReleases.create({
    bookId, mediaType: media, title: "Volume " + index, provider: "fixture", url: `https://fixture.invalid/${bookId}/${index}`,
    infoHash: (bookId * 10 + index).toString(16).padStart(40, "0"), status: index ? "snatched" : "imported",
  });
  const request = kind === "audio" ? queueAudioEditionRequest(repo, bookId, "narrated").jobId!
    : repo.createJob({ type: "import", bookId, releaseId: release(0).id, payload: { userReportedIssue: true } }).id;
  if (kind === "audio") stageAudioEdition(repo, request, candidateId, count);
  else stageBookRepair(repo, { bookId, media, candidateId, parts: count, reviewJobId: request });
  const writers = Array.from({length:count}, (_, position) => {
    const { id: releaseId, info_hash: infoHash } = release(position + 1);
    repo.bookTorrents.reserve({ infoHash, bookId, clientId: "transmission:" + randomUUID(), rootPath: root, rootToken: randomUUID() });
    repo.bookTorrents.attach(infoHash, releaseId);
    const payload = { infoHash, manifestationId: candidateId, sequenceInManifestation: position,
      ...(kind === "audio" ? { audioEditionRequestId: request } : { repairReviewJobId: request }) };
    const job = repo.createJob({ type: "download", bookId, releaseId, authorization: "independent", payload });
    if (kind === "audio") recordAudioEditionPart(repo, request, candidateId, position, { releaseId, downloadJobId: job.id });
    if (!child || position !== count - 1) return job;
    const claim = repo.operations.claim("download", { id: repo.getJobExecution(job.id)!.run_id, concurrency: 1, leaseMs: 30_000 })!;
    const key = `download:${job.id}:import`;
    repo.operations.advance(claim, () => {
      repo.bookReleases.setStatus(releaseId, "downloaded");
      const next = repo.createJob({ type: "import", bookId, releaseId, idempotencyKey: key,
        payload: { ...payload, basePath: root, selectedPaths: ["part-two"] } });
      if (kind === "audio") recordAudioEditionPart(repo, request, candidateId, position,
        { releaseId, downloadJobId: job.id, importJobId: next.id });
      return { to: "done" };
    });
    return repo.listJobsByType("import").find(row => row.release_id === releaseId)!;
  });
  return { bookId, candidateId, request, writers, media };
}

async function produce(repo: BooksRepo, root: string, group: ReturnType<typeof stage>, position: number) {
  const { bookId, candidateId, writers, media } = group;
  const job = writers[position]!;
  const source = join(root, `${bookId}-${position}.${media === "audio" ? "mp3" : "pdf"}`);
  const bytes = Buffer.from("verified volume " + source);
  writeFileSync(source, bytes);
  const path = await adoptBookContent(root, source);
  const size = bytes.length;
  repo.bookReleases.setStatus(job.release_id!, "imported");
  repo.assets.addAsset({ bookId, manifestationId: candidateId, sequenceInManifestation: position,
    sourceReleaseId: job.release_id, producerJobId: job.id, kind: "single",
    mime: media === "audio" ? "audio/mpeg" : "application/pdf", totalSize: size, durationMs: media === "audio" ? 120000 : null,
    files: [{ path, sourcePath: source, size, start: 0, end: size - 1, durationMs: media === "audio" ? 120000 : 0 }] });
}

async function publish(repo: BooksRepo, root: string, group: ReturnType<typeof stage>) {
  const { bookId, candidateId, writers, request, media } = group;
  for (const [position, job] of writers.entries())
    if (!repo.assets.findAssetByProducer(job.id)) await produce(repo, root, group, position);
  if (media === "audio") {
    await finalizeAudioEdition(repo, request, candidateId);
    expect(readAudioEditionStatus(repo, bookId, "narrated").status).toBe("ready");
  } else expect(await finalizeBookUpgrade(repo, defaultSettings({ libraryRoot: root }), candidateId)).toBe("active");
}

test.each(["before verification","at commit"])("a requested edition rejects a path change %s", async phase => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "edition-path-")));
  try {
    using db = openDatabase(":memory:");
    const repo = new BooksRepo(db);
    const group = stage(repo,root,"audio",false,1);
    const {request,candidateId,bookId} = group;
    await produce(repo,root,group,0);
    let changed = false;
    await expect(finalizeAudioEdition(repo,request,candidateId,()=>{
      if (changed || db.inTransaction !== (phase === "at commit")) return;
      changed = true;
      expect(db.run("UPDATE lifecycle_files SET path=?",[join(root,"missing.mp3")]).changes).toBe(1);
    })).rejects.toThrow(phase === "at commit" ? "Publication changed" : "could not be verified");
    expect(changed).toBe(true);
    expect(readAudioEditionStatus(repo,bookId,"narrated").status).not.toBe("ready");
    expect(repo.assets.editions(bookId).audio).toBeFalsy();
  } finally { rmSync(root,{recursive:true,force:true}); }
});

test.each(["audio","repair"] as const)("an upgrade cannot turn a %s assignment into an ordinary import", kind => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "directed-upgrade-")));
  const file = join(root,"app.sqlite");
  try {
    const jobs = [];
    {
      using db = openDatabase(file);
      const repo = new BooksRepo(db);
      for (const child of [true,false]) jobs.push(stage(repo,root,kind,child,1).writers[0]!);
      legacyWriterCommands(db);
      db.exec("DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_writer_destinations; DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=31");
      db.run("UPDATE jobs SET payload_json=json_object('infoHash',payload_json ->> '$.infoHash') WHERE id=?",[jobs[0]!.id]);
      db.run("UPDATE jobs SET payload_json=json_remove(payload_json,'$.audioEditionRequestId','$.repairReviewJobId') WHERE id=?",[jobs[1]!.id]);
      upgradeInstallation(db);
    }
    using db = openDatabase(file);
    const repo = new BooksRepo(db);
    for (const job of jobs) expect(repo.acquisitionParts!.destination({...job,payload_json:null})).toBeNull();
  } finally { rmSync(root,{recursive:true,force:true}); }
});

test.each(["restart", "revision 31"])("one-part directed imports keep their exact writer across %s", async mode => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "directed-single-")));
  const file = join(root, "app.sqlite");
  try {
    const groups:ReturnType<typeof stage>[] = [];
    const invalid:ReturnType<typeof stage>[] = [];
    {
      using db = openDatabase(file);
      const repo = new BooksRepo(db);
      for (const kind of ["audio","repair"] as const) {
        for (const child of [false,true]) {
          const group = stage(repo,root,kind,child,1);
          await produce(repo,root,group,0);
          groups.push(group);
        }
        const wrong = stage(repo,root,kind,false,1);
        await produce(repo,root,wrong,0);
        invalid.push(wrong);
      }
      if (mode === "revision 31") {
        legacyWriterCommands(db);
        db.exec("DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_writer_destinations; DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=31");
      }
      const loseAssignment = mode === "restart" ? "DELETE FROM lifecycle_writer_destinations WHERE job_id=?"
        : "UPDATE jobs SET payload_json=json_remove(payload_json,'$.repairReviewJobId','$.audioEditionRequestId') WHERE id=?";
      for (const group of invalid) expect(db.run(loseAssignment,[group.writers[0]!.id]).changes).toBe(1);
      if (mode === "revision 31") upgradeInstallation(db);
    }
    using db = openDatabase(file);
    const repo = new BooksRepo(db);
    for (const group of groups) {
      await publish(repo,root,group);
      expect(repo.assets.listAssetsByManifestation(group.candidateId)).toHaveLength(1);
    }
    for (const group of invalid) {
      if (group.media === "audio") {
        await expect(finalizeAudioEdition(repo,group.request,group.candidateId)).rejects.toThrow("ordered parts");
        expect(readAudioEditionStatus(repo,group.bookId,"narrated").status).not.toBe("ready");
      } else expect(await finalizeBookUpgrade(repo,defaultSettings({libraryRoot:root}),group.candidateId)).toBe("retained");
    }
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { rmSync(root,{recursive:true,force:true}); }
});

test("directed writers failed before or after output can retry after shared upgrade", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "directed-retry-")));
  const file = join(root, "app.sqlite");
  const groups: ReturnType<typeof stage>[] = [];
  const cancelled: ReturnType<typeof stage>[] = [];
  try {
    {
      using db = openDatabase(file);
      const repo = new BooksRepo(db);
      const archived: number[] = [];
      const claim = (job: ReturnType<typeof stage>["writers"][number]) => repo.operations.claim(job.type, {
        id: repo.getJobExecution(job.id)!.run_id, concurrency: 1, leaseMs: 30_000,
      })!;
      for (const child of [false,true]) {
        for (const archive of [false,true]) {
          for (const committed of [false,true]) {
            const group = stage(repo, root, archive ? "repair" : "audio", child);
            const [a,b] = group.writers;
            await produce(repo, root, group, 0);
            repo.operations.advance(claim(a!), () => ({ to: "done" }));
            if (committed) await produce(repo, root, group, 1);
            repo.operations.advance(claim(b!), () => ({ to: "retry", reason: "interrupted", at: Date.now(), limit: 1 }));
            if (archive) archived.push(group.bookId);
            groups.push(group);
          }
        }
        // Even an exact output cannot turn cancellation into a failed writer.
        const stopped = stage(repo, root, "audio", child);
        await produce(repo, root, stopped, 1);
        repo.markJobCancelled(stopped.writers[1]!.id);
        if (child) archived.push(stopped.bookId);
        cancelled.push(stopped);
      }
      db.run(`CREATE TABLE terminal_history AS
        SELECT j.id AS job_id,e.run_id,j.execution_generation AS generation,j.type,
          CASE o.status WHEN 'done' THEN 'succeeded' ELSE o.status END AS status,
          j.created_at AS updated_at,NULL AS error,1 AS attempt_count,NULL AS failure_json
        FROM jobs j JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
        WHERE j.book_id IN (SELECT value FROM json_each(?)) AND o.status IN ('done','failed','cancelled')`,
        [JSON.stringify(archived)]);
      db.exec("DELETE FROM operations WHERE id IN (SELECT run_id FROM terminal_history)");
      legacyWriterCommands(db);
      db.transaction(() => importParts(db))();
      db.exec("DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_writer_destinations; DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=31");
      upgradeInstallation(db);
    }
    using reopened = openDatabase(file);
    const repo = new BooksRepo(reopened);
    for (const group of groups) {
      const [a,b] = group.writers;
      expect(repo.getJobStatus(a!.id)).toBe("succeeded");
      expect(repo.getJobStatus(b!.id)).toBe("failed");
      expect(repo.retryJob(b!.id).status).toBe("queued");
      expect(repo.acquisitionParts!.get("book:"+group.candidateId)?.slots.map(slot => slot.writer))
        .toEqual([a!.id,b!.id]);
      await publish(repo, root, group);
      expect(repo.assets.listAssetsByManifestation(group.candidateId)).toHaveLength(2);
    }
    for (const group of cancelled) expect(repo.acquisitionParts!.get("book:"+group.candidateId)).toBeNull();
  } finally { rmSync(root, { recursive: true, force: true }); }
});
