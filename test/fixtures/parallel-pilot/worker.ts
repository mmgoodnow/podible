import { Database } from "bun:sqlite";
import path from "node:path";
import { initializeApplication } from "../../../src/db";
import { testStores } from "../stores";
import { defaultSettings } from "@podible/application/settings";
import { lab } from "./lab";
import { packServices, createPackJob } from "./pack";
import { chapterDeps, createChapterJob } from "./chapters";
import { z } from "zod";

const [root, , kind, fault] = z
  .tuple([z.string(), z.literal("sqlite"), z.enum(["tv", "chapter"]), z.string()])
  .parse(process.argv.slice(2));
if (process.env.CONFIG_DIR !== root || process.env.TMPDIR !== root)
  throw new Error("Expected isolated pilot environment");
const run = lab(root, fault);
const db = new Database(path.join(root, "app.sqlite"));
db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
initializeApplication(db);
const repo = testStores(db);
const services = packServices(run);
const settings = defaultSettings();
settings.agents.apiKey = "fixture-no-network";
settings.tv.managedRoot = root;
settings.tv.plexViewPath = path.join(root, "views", "plex", "tv");
if (!repo.settings.getJsonState<number>("pilot-job")) repo.settings.updateSettings(settings);
const ctx = { db: repo.db, getSettings: () => repo.settings.ensureSettings(), tvServices: services, onLog() {} };
// A loaded CI runner can deschedule the child for longer than 450 ms.
const leaseMs = 2500;
const previous = repo.settings.getJsonState<number>("pilot-job");
let tick: () => Promise<unknown>;
{
  const { operationDispatcher } = await import("../../../src/worker/operation-dispatcher");
  const next = operationDispatcher(ctx, { leaseMs, afterBatch: run.checkpoint, chapterDeps: chapterDeps(run) });
  if (previous) repo.operations.signalTransfers();
  tick = async () => {
    const advanced = await next();
    const id = repo.jobs.getJobExecution(jobId)!.run_id;
    if (repo.operations.get(id)?.status === "waiting") await run.checkpoint("transfer");
    return advanced;
  };
}
const jobId = previous ?? (kind === "tv" ? createPackJob(repo) : createChapterJob(repo, root)).id;
repo.settings.setJsonState("pilot-job", jobId);
run.trace("ready");
for (;;) {
  const advanced = await tick();
  const job = repo.jobs.getJob(jobId)!;
  if (job.status === "succeeded") break;
  if (job.status === "cancelled" || job.status === "failed") throw new Error("Worker failed: " + job.error);
  if (!advanced) await Bun.sleep(10);
}
run.trace("finished");

db.close();
