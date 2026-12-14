import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { existsSync, readFileSync } from "node:fs";
import { mkdtemp, realpath, readFile, rm, utimes } from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { BooksRepo } from "../../src/repo";
import { loadStoredManifestationTranscriptPayload } from "../../src/library/chapter-analysis";
import { machineReader } from "../fixtures/movie-machine/scheduler";
import { jobJournalReader } from "../../src/worker/job-journal";

type Engine = "pilot" | "reflow" | "sqlite";
type Fault = "adding" | "transfer" | "probes" | "adopt" | "chunks" | "response" | "curation";
function payload(db: Database, engine: Engine, root: string, run: string) {
  type Size = { rows: number; bytes: number };
  if (engine === "sqlite") {
    expect(existsSync(path.join(root, "execution.sqlite"))).toBe(false);
    return db.query<Size, [string]>("SELECT 1 AS rows,coalesce(length(CAST(state_json AS BLOB)),0) AS bytes FROM operations WHERE id=?").get(run)!;
  }
  if (engine === "reflow") {
    using exec = new Database(path.join(root, "execution.sqlite"), { readonly: true });
    return exec
      .query<
        Size,
        [string]
      >("SELECT count(*) AS rows,sum(length(CAST(output AS BLOB))) AS bytes FROM workflow_steps WHERE run_id=?")
      .get(run)!;
  }
  return db
    .query<Size, [string, string]>(
      `SELECT count(*) AS rows,sum(length(CAST(value AS BLOB))) AS bytes FROM
   (SELECT state AS value FROM pilot_runs WHERE id=? UNION ALL SELECT value FROM pilot_parts WHERE run=?)`,
    )
    .get(run, run)!;
}
async function run(engine: Engine, fault: Fault, changeMember: boolean | "owner" = false) {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "parallel-pilot-")));
  const tv = fault === "adding" || fault === "transfer" || fault === "probes" || fault === "adopt";
  const events = () => readFileSync(path.join(root, "calls"), "utf8").trim().split("\n");
  const launch = (at: string) =>
    Bun.spawn(
      [
        process.execPath,
        "run",
        path.resolve(import.meta.dir, "../fixtures/parallel-pilot/worker.ts"),
        root,
        engine,
        tv ? "tv" : "chapter",
        at,
      ],
      {
        env: { ...process.env, CONFIG_DIR: root, TMPDIR: root, PODIBLE_TRANSCRIPTION_OPENAI_CONCURRENCY: "3" },
        stderr: "pipe",
        stdout: "ignore",
        stdin: "ignore",
      },
    );
  async function execute(at: string) {
    const start = performance.now();
    const child = launch(at);
    const errors = new Response(child.stderr).text();
    try {
      while (child.exitCode === null && child.signalCode === null) {
        if (performance.now() - start > 15000) throw new Error("Timed out at " + at + ": " + events().join(","));
        if (at !== "resume" && existsSync(path.join(root, "paused"))) {
          if (at === "response" || at === "chunks") {
            const chunks = Array.from(new Bun.Glob("transcripts/chunks/**/*.json").scanSync(root));
            if (chunks.length !== 3) {
              await Bun.sleep(5);
              continue;
            }
          }
          child.kill("SIGKILL");
          await child.exited;
          expect(String(child.signalCode)).toBe("SIGKILL");
          return;
        }
        await Bun.sleep(5);
      }
      if (changeMember && at === "resume") {
        expect(await child.exited).not.toBe(0);
        expect(await errors).toContain(changeMember === "owner"
          ? "Transfer no longer matches its saved binding" : "Previously verified video source file changed");
        return;
      }
      if (at !== "resume" || (await child.exited) !== 0)
        throw new Error("Unexpected exit during " + at + ": " + (await errors));
    } finally {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await child.exited;
    }
  }
  try {
    await execute(fault);
    using db = new Database(path.join(root, "app.sqlite"));
    const repo = new BooksRepo(db);
    if (engine === "sqlite") repo.useOperationJobs();
    else repo.bindJobJournalReader(
      engine === "pilot" ? machineReader(db) : jobJournalReader(path.join(root, "execution.sqlite")),
    );
    const jobId = repo.getJsonState<number>("pilot-job")!;
    const runId = repo.getJobExecution(jobId)!.run_id;
    const job = repo.getJob(jobId)!;
    const { manifestationId, acquisitionId } = JSON.parse(job.payload_json!);
    const before = events();
    const waiting = payload(db, engine, root, runId);
    if (tv) {
      const target = repo.tv.acquisition(acquisitionId)!.target_id;
      expect(repo.tv.activeEpisodes(target)).toHaveLength(0);
      expect(repo.tv.versionSources(target)).toHaveLength(0);
      expect(repo.tv.downloads(target)).toHaveLength(fault === "adding" ? 0 : 1);
      if (fault === "adding") {
        const op = repo.operations.get(runId)!;
        expect(op.stage).toBe("adding");
        expect(op.state_json).not.toContain("https:");
        expect(before).toContain("add");
      }
      expect(before.filter((e) => e.startsWith("probed:"))).toHaveLength(
        fault === "transfer" || fault === "adding" ? 0 : fault === "probes" ? 4 : 9);
      if (fault === "transfer") {
        const op = repo.operations.get(runId)!;
        expect(op).toMatchObject({ stage: "observe-transfer", status: "waiting", lease: null });
        expect(JSON.parse(op.state_json!).saved.progress.lastBytes).toBeGreaterThan(0);
      }
      if (engine === "pilot") expect(db.query("SELECT count(*) AS n FROM pilot_parts").get()).toEqual({ n: 4 });
      if (changeMember) {
        const member = Array.from(new Bun.Glob("downloads/**/E1.mkv").scanSync({ cwd: root, onlyFiles: false }));
        expect(member).toHaveLength(1);
        if (changeMember === "owner") db.exec("UPDATE media_torrents SET ownership_tag='other'");
        else await utimes(path.join(root, member[0]!), 1, 1);
        await execute("resume");
        expect(repo.getJobStatus(jobId)).toBe("failed");
        expect(repo.tv.activeEpisodes(target)).toHaveLength(0);
        expect(repo.tv.versionSources(target)).toHaveLength(0);
        expect(events()).not.toContain("verify");
        return;
      }
    } else {
      expect(repo.chapters.analysis(manifestationId)?.status).not.toBe("succeeded");
      expect(before.filter((e) => e.startsWith("judge:"))).toHaveLength(fault === "curation" ? 2 : 0);
      expect(repo.chapters.transcript(manifestationId)?.status === "succeeded").toBe(fault === "curation");
    }
    // Exclude downtime from the measurement. Waiting longer than the worker's
    // lease separates restart work from waiting for a dead worker's claim.
    const downtime = process.env.PODIBLE_PILOT_EXPIRE_LEASE === "1" ? (engine === "sqlite" ? 2800 : 750) : 0;
    if (downtime) await Bun.sleep(downtime);
    const start = performance.now();
    await execute("resume");
    const recovery = Math.round(performance.now() - start);
    expect(repo.getJobStatus(jobId)).toBe("succeeded");
    if (engine === "sqlite") {
      expect(repo.operations.get(runId)?.state_json).toBeNull();
      expect(repo.listJobCommands()).toEqual([]);
    }
    expect(repo.getJobExecution(jobId)?.run_id).toBe(runId);
    const after = events();
    if (tv) {
      const target = repo.tv.acquisition(acquisitionId)!.target_id;
      expect(repo.tv.activeEpisodes(target)).toHaveLength(8);
      expect(repo.tv.downloads(target)).toHaveLength(1);
      expect(repo.tv.publications()).toHaveLength(0);
      const versions = repo.tv.versionSources(target);
      expect(versions).toHaveLength(1);
      const files = versions[0]!.version.files;
      expect(new Set(files.map((f) => f.id)).size).toBe(8);
      const contents = await Promise.all(
        files.map((f) => readFile(path.join(root, "objects", f.relativePath), "utf8")),
      );
      expect(contents.sort()).toEqual(Array.from({ length: 8 }, (_, i) => "tvdb:" + (901 + i)));
      if (fault === "adding") {
        expect(after.filter(e => e === "ensure")).toHaveLength(2);
        expect(after.filter(e => e === "metainfo")).toHaveLength(1);
      }
      for (const call of ["search", "select", "map", "add", "seal", "verify"])
        expect(after.filter((e) => e === call)).toHaveLength(1);
      expect(after.filter((e) => e.startsWith("probe:")).sort()).toEqual(
        Array.from({ length: 9 }, (_, i) => "probe:" + i),
      );
    } else {
      const transcript = await loadStoredManifestationTranscriptPayload(repo, manifestationId);
      expect(transcript?.words.map((word) => word.token)).toEqual(Array.from({ length: 6 }, (_, i) => "word" + i));
      const analysis = repo.chapters.analysis(manifestationId)!;
      expect(analysis.status).toBe("succeeded");
      expect(JSON.parse(analysis.chapters_json!)).toEqual(
        Array.from({ length: 4 }, (_, i) => ({ title: "Chapter " + (i + 1), startTime: i * 900 })),
      );
      const expected = Array.from({ length: 6 }, (_, i) => "chunk:" + i);
      if (fault === "response") {
        const calls = before.filter((e) => e.startsWith("chunk:"));
        expect(calls).toHaveLength(4);
        expect(before).toContain(calls[3]!.replace("chunk:", "response:"));
        expected.push(calls[3]!);
      }
      expect(after.filter((e) => e.startsWith("chunk:")).sort()).toEqual(expected.sort());
      expect(after.filter((e) => e.startsWith("judge:")).sort()).toEqual([
        "judge:0",
        "judge:1",
        "judge:2",
        "judge:3",
      ]);
    }
    const begin = tv ? "probe:" : "chunk:",
      end = tv ? "probed:" : "response:";
    let max = 0,
      active = 0;
    for (const e of after) {
      if (e === "ready") active = 0;
      if (e.startsWith(begin)) max = Math.max(max, ++active);
      if (e.startsWith(end)) active--;
    }
    expect(max).toBeGreaterThan(1);
    expect(max).toBeLessThanOrEqual(tv ? 4 : 3);
    return { engine, fault, downtime, recovery, max, waiting, finished: payload(db, engine, root, runId) };
  } finally {
    await rm(root, { recursive: true, force: true });
  }
}
for (const engine of ["reflow", "pilot", "sqlite"] as const)
  test(
    engine + " refuses changed TV content after restart",
    async () => {
      await run(engine, "adopt", true);
    },
    40000,
  );

test("sqlite reconciles a TV pack accepted immediately before process death", async () => {
  await run("sqlite", "adding");
}, 20000);

test("sqlite resumes a partially downloaded pack after restart and a completion event", async () => {
  await run("sqlite", "transfer");
}, 20000);

test("sqlite refuses a pack transferred to another owner after inspection", async () => {
  await run("sqlite", "probes", "owner");
}, 20000);

const rounds = Number(process.env.PODIBLE_PARALLEL_SAMPLES ?? 1);
if (!Number.isSafeInteger(rounds) || rounds < 1 || rounds > 50) throw new Error("Use 1-50 samples");
for (const fault of ["probes", "adopt", "chunks", "response", "curation"] as const) {
  const engines: Engine[] = ["reflow", "pilot", "sqlite"];
  for (const engine of engines)
    test(
      engine + " resumes after SIGKILL: " + fault,
      async () => {
        for (let i = 0; i < rounds; i++) {
          const result = await run(engine, fault);
          if (process.env.PODIBLE_PARALLEL_SAMPLES) console.log(JSON.stringify(result));
        }
      },
      40000 * rounds,
    );
}
