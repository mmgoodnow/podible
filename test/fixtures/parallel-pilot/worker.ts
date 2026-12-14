import { Database } from "bun:sqlite";
import path from "node:path";
import { runMigrations, finalizeJobJournalMigration } from "../../../src/db";
import { BooksRepo } from "../../../src/repo";
import { defaultSettings } from "../../../src/settings";
import { createJobExecutionRuntime } from "../../../src/worker/execution";
import { processChapterAnalysisJob } from "../../../src/library/chapter-analysis";
import { acquireTv } from "../../../src/tv/acquisition";
import { scheduler } from "../movie-machine/scheduler";
import { lab, parts, initParts } from "./lab";
import { advancePack, packState, packServices, createPackJob } from "./pack";
import { advanceChapters, chapterState, chapterDeps, createChapterJob } from "./chapters";
import { z } from "zod";

const [root, engine, kind, fault] = z
  .tuple([z.string(), z.enum(["pilot", "reflow", "sqlite"]), z.enum(["tv", "chapter"]), z.string()])
  .parse(process.argv.slice(2));
if (process.env.CONFIG_DIR !== root || process.env.TMPDIR !== root)
  throw new Error("Expected isolated pilot environment");
const run = lab(root, fault);
const db = new Database(path.join(root, "app.sqlite"));
db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
runMigrations(db);
if (engine === "sqlite") finalizeJobJournalMigration(db);
const repo = new BooksRepo(db);
const services = packServices(run);
const settings = defaultSettings();
settings.agents.apiKey = "fixture-no-network";
settings.tv.managedRoot = root;
settings.tv.plexViewPath = path.join(root, "views", "plex", "tv");
if (!repo.getJsonState<number>("pilot-job")) repo.updateSettings(settings);
const ctx = { repo, getSettings: () => repo.getSettings(), tvServices: services, onLog() {} };
// A loaded CI runner can deschedule the child for longer than 450 ms.
const leaseMs = engine === "sqlite" ? 2500 : 450;
const previous = repo.getJsonState<number>("pilot-job");
const state = kind === "tv" ? packState : chapterState;
const first = state.parse({ stage: "start" });
let tick: () => Promise<unknown>;
let stop: () => Promise<void> = async () => {};
if (engine === "reflow") {
  const probes = new Set<string>();
  const runtime = await createJobExecutionRuntime(ctx, path.join(root, "execution.sqlite"), {
    leaseMs,
    retryDelayMs: 1,
    processJob: (scoped, job) =>
      kind === "tv" ? acquireTv(scoped, job, services) : processChapterAnalysisJob(scoped, job, chapterDeps(run)),
    onCheckpoint: async (_, name) => {
      if (name.endsWith(":adopt-group:0")) await run.checkpoint("adopt");
      if (/:probe:[0-3]$/.test(name)) {
        probes.add(name);
        if (probes.size === 4) await run.checkpoint("probes");
      }
    },
  });
  tick = () => runtime.reconcile();
  stop = () => runtime.stop();
} else if (engine === "sqlite") {
  const { operationDispatcher } = await import("../../../src/worker/operation-dispatcher");
  const next = operationDispatcher(ctx, { leaseMs, afterBatch: run.checkpoint, chapterDeps: chapterDeps(run) });
  if (previous) repo.operations.signalTransfers();
  tick = async () => {
    const advanced = await next();
    const id = repo.getJobExecution(jobId)!.run_id;
    if (repo.operations.get(id)?.status === "waiting") await run.checkpoint("transfer");
    return advanced;
  };
} else {
  const machine = scheduler(db, repo, {
    initial: first,
    decode: (v) => state.parse(v),
    leaseMs,
    renewLease: true,
    checkpoint: async () => {},
    advance: async (job, cursor, scoped, guard) => {
      const children = parts(db, scoped, job.id, guard);
      if (kind === "tv") return advancePack(services, scoped, job, packState.parse(cursor), children, run, guard);
      return advanceChapters({ ...ctx, repo: scoped }, job, chapterState.parse(cursor), children, run, guard);
    },
  });
  initParts(db);
  tick = () => machine.tick();
}
const jobId = previous ?? (kind === "tv" ? createPackJob(repo) : createChapterJob(repo, root)).id;
repo.setJsonState("pilot-job", jobId);
run.trace("ready");
for (;;) {
  const advanced = await tick();
  const job = repo.getJob(jobId)!;
  if (job.status === "succeeded") break;
  if (job.status === "cancelled" || job.status === "failed") throw new Error("Worker failed: " + job.error);
  if (!advanced) await Bun.sleep(10);
}
run.trace("finished");
await stop();
db.close();
