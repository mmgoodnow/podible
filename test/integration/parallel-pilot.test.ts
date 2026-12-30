import { pendingVideo } from "../fixtures/video-state";
import { operationRow } from "../fixtures/operation-row";
import { forTranscriptReads } from "../fixtures/inputs";
import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { existsSync, readFileSync } from "node:fs";
import { mkdtemp, realpath, readFile, rm, utimes, writeFile } from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { testStores } from "../fixtures/stores";
import { loadStoredManifestationTranscriptPayload } from "../../src/library/chapter-analysis";

type Engine = "sqlite";
type Fault = "adding" | "transfer" | "probes" | "probing" | "adopt" | "chunks" | "response" | "curation";
function payload(db: Database, engine: Engine, root: string, run: string) {
  type Size = { rows: number; bytes: number };
    expect(existsSync(path.join(root, "execution.sqlite"))).toBe(false);
    return db.query<Size, [string]>("SELECT 1 AS rows,coalesce(length(CAST(state_json AS BLOB)),0) AS bytes FROM operations WHERE id=?").get(run)!;
}
async function run(engine: Engine, fault: Fault, changeMember: boolean | "owner" | "same-size" = false) {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "parallel-pilot-")));
  const tv = fault === "adding" || fault === "transfer" || fault === "probes" || fault === "probing" || fault === "adopt";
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
          if (at === "probing") {
            using pending = new Database(path.join(root,"app.sqlite"), {readonly:true});
            const row = pending.query("SELECT count(*) FROM operations o,json_each(o.state_json,'$.measurements') WHERE o.kind='acquisition'").values()[0];
            if (row?.[0] !== 3) {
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
        // Check the durable outcome after the worker exits. A rejection
        // may end in a scheduled retry instead of a terminal error.
        if ((await child.exited) !== 0 && changeMember !== "owner")
          expect(await errors).toContain("Changed or unsafe publication source");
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
    const repo = testStores(db);
    const jobId = repo.settings.getJsonState<number>("pilot-job")!;
    const runId = operationRow(repo.db, jobId)!.id;
    const job = repo.jobs.getJob(jobId)!;
    const { manifestationId, acquisitionId } = JSON.parse(job.payload_json!);
    const before = events();
    const waiting = payload(db, engine, root, runId);
    if (tv) {
      const target = repo.tv.acquisition(Number(acquisitionId.slice(3)))!.target_id;
      expect(repo.tv.activeEpisodes(target)).toHaveLength(0);
      expect(db.query("SELECT id FROM tv_version_keys WHERE target_id=?").all(target)).toHaveLength(0);
      expect(repo.tv.downloads(target)).toHaveLength(fault === "adding" ? 0 : 1);
      if (fault === "adding") {
        const op = repo.operations.get(runId)!;
        expect(op).toMatchObject({stage:"run",status:"running"});
        expect(op.state_json ?? "").not.toContain("https:");
        const intent = db.query<{action:string}, [string]>(
          "SELECT decision -> '$.effects[0].action' AS action FROM lifecycle_engine_events WHERE acquisition_id=? ORDER BY id DESC LIMIT 1",
        ).get(acquisitionId)!;
        expect(JSON.parse(intent.action)).toMatchObject({kind:"add",release:"season"});
        expect(intent.action).not.toContain("https:");
        expect(before).toContain("add");
      }
      expect(before.filter((e) => e.startsWith("probed:"))).toHaveLength(
        fault === "transfer" || fault === "adding" ? 0 : fault === "probes" || fault === "probing" ? 4 : 9);
      if (fault === "probes" || fault === "probing") {
        const saved = JSON.parse(repo.operations.get(runId)!.state_json!).measurements;
        expect(Object.keys(saved)).toHaveLength(fault === "probing" ? 3 : 4);
      }
      if (fault === "adopt") expect(before).toContain("adopted:4");
      if (fault === "transfer") {
        const op = repo.operations.get(runId)!;
        expect(op).toMatchObject({ stage: "run", status: "waiting", lease: null });
        expect(JSON.parse(op.state_json!)).toMatchObject({ wake: "transfer-poll" });
        const receipt = db.query<{state:string}, [string]>(
          "SELECT event ->> '$.receipt.result.value.state' AS state FROM lifecycle_engine_events WHERE acquisition_id=? ORDER BY id DESC LIMIT 1",
        ).get(acquisitionId)!;
        expect(receipt.state).toBe("receiving");
        expect(Number(before.find(call => call.startsWith("received:"))?.split(":")[1])).toBeGreaterThan(0);
      }
      if (changeMember) {
        const member = Array.from(new Bun.Glob("downloads/**/Pilot Season S01E01 720p WEB.mkv").scanSync({ cwd: root, onlyFiles: false }));
        expect(member).toHaveLength(1);
        if (changeMember === "owner") {
          const owners = db.query<{transfer_id:string;work_id:string},[string]>(`
            SELECT DISTINCT c.transfer_id,c.work_id FROM lifecycle_transfer_custody c
            JOIN lifecycle_source_pairs s ON s.transfer_id=c.transfer_id
            WHERE s.acquisition_id=?`).all(acquisitionId);
          expect(owners).toHaveLength(1);
          const {transfer_id,work_id} = owners[0]!;
          db.transaction(()=>new InventoryStore(db).claimCustody(transfer_id,"tv:other",work_id))();
          expect(db.query("SELECT work_id FROM lifecycle_transfer_custody WHERE transfer_id=?").values(transfer_id)).toEqual([["tv:other"]]);
        } else {
          const source = path.join(root, member[0]!);
          if (changeMember === "same-size") {
            const bytes = await readFile(source);
            await writeFile(source, Buffer.alloc(bytes.length, 42));
          }
          await utimes(source, 1, 1);
        }
        await execute("resume");
        // A rejected source may leave a retry scheduled. It cannot
        // advance to verification, even if the failure is retryable.
        expect(repo.tv.activeEpisodes(target)).toHaveLength(0);
        const stopped = repo.operations.get(runId)!;
        expect(["ready","failed"]).toContain(stopped.status);
        expect(stopped.failures).toBeGreaterThan(0);
        if (changeMember !== "owner") expect(stopped.failure).toBe("publication-failed");
        expect(db.query("SELECT id FROM tv_version_keys WHERE target_id=?").all(target)).toHaveLength(0);
        expect(events().filter(e => e.startsWith("verify:"))).toEqual([]);
        if (changeMember === "same-size")
          expect(events().filter(e => e === "probe:0")).toHaveLength(1);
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
    expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    if (engine === "sqlite") {
      expect(repo.operations.get(runId)?.state_json).toBeNull();
    }
    expect(operationRow(repo.db, jobId)?.id).toBe(runId);
    const after = events();
    if (tv) {
      const target = repo.tv.acquisition(Number(acquisitionId.slice(3)))!.target_id;
      expect(repo.tv.activeEpisodes(target)).toHaveLength(8);
      expect(repo.tv.downloads(target)).toHaveLength(1);
      expect(pendingVideo(repo.tv)).toHaveLength(0);
      const versions = new Set(repo.tv.activeEpisodes(target).map(row => row.version_id));
      expect(versions.size).toBe(1);
      const files = repo.tv.version([...versions][0]!)!.files;
      expect(new Set(files.map((f) => f.id)).size).toBe(8);
      const contents = await Promise.all(
        files.map((f) => readFile(path.join(root, "objects", f.relativePath), "utf8")),
      );
      expect(contents.sort()).toEqual(Array.from({ length: 8 }, (_, i) => "tvdb:" + (901 + i)));
      if (fault === "adding") {
        expect(after.filter(e => e === "ensure")).toHaveLength(1);
        expect(after.filter(e => e === "metainfo")).toHaveLength(1);
      }
      for (const call of ["search", "read-listings", "read-files:declared", "read-files:observed", "add"])
        expect(after.filter((e) => e === call), call).toHaveLength(1);
      expect(after.filter(e => e.startsWith("verify:")).sort()).toEqual(
        Array.from({ length: 8 }, (_, i) => "verify:tvdb:" + (901 + i)),
      );
      // The daemon durably gives up write access before adoption. The
      // worker also checks each inspected member and its binding.
      expect(after.filter(e => e === "seal")).toHaveLength(1);
      expect(after.filter(e => e.startsWith("probe:")).sort()).toEqual(
        [...Array.from({ length: 9 }, (_, i) => "probe:" + i), ...(fault === "probing" ? ["probe:3"] : [])].sort(),
      );
    } else {
      const transcript = await loadStoredManifestationTranscriptPayload(forTranscriptReads(repo), manifestationId);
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
for (const engine of ["sqlite"] as const)
  test(
    engine + " refuses changed TV content after restart",
    async () => {
      await run(engine, "adopt", true);
    },
    40000,
  );

test("sqlite refuses same-size replacement bytes after a durable probe checkpoint", async () => {
  await run("sqlite", "probes", "same-size");
}, 20000);

test("sqlite reconciles a TV pack accepted immediately before process death", async () => {
  await run("sqlite", "adding");
}, 20000);

test("sqlite resumes a partially downloaded pack after restart and a completion event", async () => {
  await run("sqlite", "transfer");
}, 20000);

test("sqlite refuses a pack transferred to another owner after inspection", async () => {
  await run("sqlite", "adopt", "owner");
}, 20000);

const rounds = Number(process.env.PODIBLE_PARALLEL_SAMPLES ?? 1);
if (!Number.isSafeInteger(rounds) || rounds < 1 || rounds > 50) throw new Error("Use 1-50 samples");
for (const fault of ["probes", "probing", "adopt", "chunks", "response", "curation"] as const) {
  const engines: Engine[] = ["sqlite"];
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
