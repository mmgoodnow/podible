import { grantDestination } from "@podible/lifecycle/contributions";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { finalizeAudioEdition, queueAudioEditionRequest, readAudioEditionStatus, stageAudioEdition } from "../../src/library/audio-editions";
import { PENDING_EDITION_SCORE } from "../../src/library/asset-selection";
import { finalizeBookUpgrade, stageBookRepair } from "../../src/library/quality-state";
import { adoptBookContent } from "../../src/library/book-storage";

function historicalRepo(db: ReturnType<typeof openDatabase>) {
  db.exec(`CREATE TABLE IF NOT EXISTS terminal_history (
    job_id INTEGER,run_id TEXT,generation INTEGER,type TEXT,status TEXT,updated_at TEXT,
    error TEXT,attempt_count INTEGER,failure_json TEXT)`);
  return new BooksRepo(db);
}

function stage(repo: BooksRepo, root: string, kind: "audio" | "repair", count = 2, child = true) {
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
    repo.bookReleases.setStatus(releaseId, "downloaded");
    const db = repo["db"];
    const parent = repo.transaction(() => {
      const now = new Date().toISOString();
      const id = Number(db.run(`INSERT INTO jobs(type,book_id,release_id,created_at,acquisition_id)
        VALUES ('download',?,?,?,?)`,[bookId,releaseId,now,"book:"+releaseId]).lastInsertRowid);
      const run = "job:download:"+id+":0";
      db.run("INSERT INTO job_executions(job_id,run_id) VALUES (?,?)",[id,run]);
      db.run("INSERT INTO terminal_history VALUES (?,?,0,'download','succeeded',?,NULL,1,NULL)",[id,run,now]);
      expect(grantDestination(db, {
        writer:id, part:0, acquisition:"book:"+releaseId, item:media+":"+bookId,
        version:"book:"+candidateId, native:infoHash, position, request, review:false,
        purpose:kind === "audio" ? "specific" : "repair",
      })).toBe(true);
      return repo.getJob(id)!;
    });
    if (!child || position !== count-1) return parent;
    return repo.createJob({ type: "import", bookId, releaseId, idempotencyKey: "download:"+parent.id+":import",
      payload: { ...payload, basePath: root, selectedPaths: ["part-" + position] } });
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
  const asset = repo.assets.addAsset({ bookId, manifestationId: candidateId, sequenceInManifestation: position,
    sourceReleaseId: job.release_id, producerJobId: job.type === "download" ? undefined : job.id, kind: "single",
    mime: media === "audio" ? "audio/mpeg" : "application/pdf", totalSize: size, durationMs: media === "audio" ? 120000 : null,
    files: [{ path, sourcePath: source, size, start: 0, end: size - 1, durationMs: media === "audio" ? 120000 : 0 }] });
  if (job.type === "download") {
    // Pre-cutover assets already had this link; archived jobs cannot issue new writes.
    expect(repo["db"].run(`UPDATE assets SET contribution_id=(
      SELECT id FROM lifecycle_contributions WHERE job_id=? AND part=0
    ) WHERE id=? AND contribution_id IS NULL`,[job.id,asset.id]).changes).toBe(1);
    expect(repo.assets.findAssetByProducer(job.id)?.id).toBe(asset.id);
  }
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
    const repo = historicalRepo(db);
    const group = stage(repo,root,"audio",1);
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

test("one-part directed imports keep their exact writer across restart", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "directed-single-")));
  const file = join(root, "app.sqlite");
  try {
    const groups:ReturnType<typeof stage>[] = [];
    const invalid:ReturnType<typeof stage>[] = [];
    {
      using db = openDatabase(file);
      const repo = historicalRepo(db);
      for (const kind of ["audio","repair"] as const) {
        for (const child of [false,true]) {
          const group = stage(repo,root,kind,1,child);
          await produce(repo,root,group,0);
          groups.push(group);
        }
        const wrong = stage(repo,root,kind,1);
        await produce(repo,root,wrong,0);
        invalid.push(wrong);
      }
      for (const group of invalid)
        expect(db.run("DELETE FROM lifecycle_contributions WHERE job_id=?",[group.writers[0]!.id]).changes).toBe(1);
    }
    using db = openDatabase(file);
    const repo = historicalRepo(db);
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

test("directed writers failed before or after output can retry after restart", async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "directed-retry-")));
  const file = join(root, "app.sqlite");
  const groups: ReturnType<typeof stage>[] = [];
  const cancelled: ReturnType<typeof stage>[] = [];
  try {
    {
      using db = openDatabase(file);
      const repo = historicalRepo(db);
      const archived: number[] = [];
      const claim = (job: ReturnType<typeof stage>["writers"][number]) => repo.operations.claim("import", {
        id: repo.getJobExecution(job.id)!.run_id, concurrency: 1, leaseMs: 30_000,
      })!;
      for (const archive of [false,true]) {
        for (const media of ["repair","audio"] as const) {
          for (const committed of [false,true]) {
            const group = stage(repo, root, media);
            const [,b] = group.writers;
            await produce(repo, root, group, 0);
            if (committed) await produce(repo, root, group, 1);
            repo.operations.advance(claim(b!), () => ({ to: "retry", reason: "interrupted", at: Date.now(), limit: 1 }));
            if (archive) archived.push(group.bookId);
            groups.push(group);
          }
        }
        // Even an exact output cannot turn cancellation into a failed writer.
        const stopped = stage(repo, root, "audio");
        await produce(repo, root, stopped, 1);
        repo.markJobCancelled(stopped.writers[1]!.id);
        if (archive) archived.push(stopped.bookId);
        cancelled.push(stopped);
      }
      db.run(`INSERT INTO terminal_history
        SELECT j.id AS job_id,e.run_id,j.execution_generation AS generation,j.type,
          CASE o.status WHEN 'done' THEN 'succeeded' ELSE o.status END AS status,
          j.created_at AS updated_at,NULL AS error,1 AS attempt_count,NULL AS failure_json
        FROM jobs j JOIN job_executions e ON e.job_id=j.id JOIN operations o ON o.id=e.run_id
        WHERE j.book_id IN (SELECT value FROM json_each(?)) AND o.status IN ('done','failed','cancelled')`,
        [JSON.stringify(archived)]);
      db.exec("DELETE FROM operations WHERE id IN (SELECT run_id FROM terminal_history)");
      db.transaction(() => {
        for (const group of [...groups,...cancelled]) {
          const id = "book:"+group.candidateId;
          const offers = group.writers.map(job=>"offer:"+job.release_id);
          repo.acquisitionParts.start({id,version:id,owner:group.media==="audio" ? group.request : null,offers});
          group.writers.forEach((job,position)=>repo.acquisitionParts.delegate({
            id,position,offer:offers[position]!,writer:job.id,release:"book:"+job.release_id,
          }));
        }
      })();
    }
    using reopened = openDatabase(file);
    const repo = new BooksRepo(reopened);
    for (const group of groups) {
      const [a,b] = group.writers;
      expect(repo.getJobStatus(a!.id)).toBe("succeeded");
      expect(repo.assets.findAssetByProducer(a!.id)?.source_release_id).toBe(a!.release_id);
      expect(repo.getJobStatus(b!.id)).toBe("failed");
      expect(repo.retryJob(b!.id).status).toBe("queued");
      expect(repo.acquisitionParts!.get("book:"+group.candidateId)?.slots.map(slot => slot.writer))
        .toEqual([a!.id,b!.id]);
      await publish(repo, root, group);
      expect(repo.assets.listAssetsByManifestation(group.candidateId)).toHaveLength(2);
    }
    for (const group of cancelled) {
      expect(repo.getJobStatus(group.writers[1]!.id)).toBe("cancelled");
      await produce(repo,root,group,0);
      await expect(finalizeAudioEdition(repo,group.request,group.candidateId)).rejects.toThrow("ordered parts");
      expect(repo.assets.editions(group.bookId).audio).toBeFalsy();
    }
  } finally { rmSync(root, { recursive: true, force: true }); }
});
