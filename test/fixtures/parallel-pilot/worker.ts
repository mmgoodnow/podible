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
const leaseMs = 450;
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
  const { claimJob } = await import("../../../src/worker/operation-admission");
  const { advanceTv } = await import("../../../src/worker/tv-operation");
  const { advanceChapters } = await import("../../../src/worker/chapter-operation");
  repo.useOperationJobs();
  if (previous) repo.operations.signalTransfers();
  tick = async () => {
    const claim = claimJob(repo, kind === "tv" ? "tv_acquire" : "chapter_analysis", leaseMs);
    if (!claim) return false;
    if (kind === "tv") await advanceTv(ctx, claim, services, run.checkpoint);
    else await advanceChapters(ctx, claim, chapterDeps(run));
    if (repo.operations.get(claim.id)?.status === "waiting") await run.checkpoint("transfer");
    return true;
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
