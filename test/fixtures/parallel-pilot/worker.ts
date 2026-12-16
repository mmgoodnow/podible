import { Database } from "bun:sqlite";
import path from "node:path";
import { initializeApplication, finalizeJobJournalMigration } from "../../../src/db";
import { BooksRepo } from "../../../src/repo";
import { defaultSettings } from "../../../src/settings";
import { lab, parts, initParts } from "./lab";
import { packServices, createPackJob } from "./pack";
import { chapterDeps, createChapterJob } from "./chapters";
import { z } from "zod";

const [root, engine, kind, fault] = z
  .tuple([z.string(), z.literal("sqlite"), z.enum(["tv", "chapter"]), z.string()])
  .parse(process.argv.slice(2));
if (process.env.CONFIG_DIR !== root || process.env.TMPDIR !== root)
  throw new Error("Expected isolated pilot environment");
const run = lab(root, fault);
const db = new Database(path.join(root, "app.sqlite"));
db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
initializeApplication(db);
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
let tick: () => Promise<unknown>;
{
  const { operationDispatcher } = await import("../../../src/worker/operation-dispatcher");
  const next = operationDispatcher(ctx, { leaseMs, afterBatch: run.checkpoint, chapterDeps: chapterDeps(run) });
  if (previous) repo.operations.signalTransfers();
  tick = async () => {
    const advanced = await next();
    const id = repo.getJobExecution(jobId)!.run_id;
    if (repo.operations.get(id)?.status === "waiting") await run.checkpoint("transfer");
    return advanced;
  };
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

db.close();
