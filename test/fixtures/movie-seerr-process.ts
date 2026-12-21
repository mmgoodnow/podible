import { workerInvoker } from "../../src/worker/invoker";
import { appendFileSync } from "node:fs";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "./stores";
import { testWorker } from "./native-worker";
import { createFixtureMovieServices } from "./movie-services";
import { createFixtureSeerrSource, seerrRequest } from "./seerr";

const [root, stopAt = ""] = process.argv.slice(2);
const db = new Database(`${root}/app.sqlite`);
initializeApplication(db);
db.exec("CREATE TABLE IF NOT EXISTS fixture_seerr_calls (kind TEXT)");
const repo = testStores(db);
const fixture = createFixtureMovieServices(root);
fixture.addOffer("process-canary", 1920);
const feed = createFixtureSeerrSource([seerrRequest(100), seerrRequest(101)]);
feed.source.latest = async () => {
  db.query("INSERT INTO fixture_seerr_calls VALUES('latest')").run();
  return seerrRequest(100);
};
const movie = feed.source.movie;
feed.source.movie = async (id) => {
  db.query("INSERT INTO fixture_seerr_calls VALUES('metadata')").run();
  const result = await movie(id);
  await stopAfter('seerr:metadata:101');
  return result;
};
let paused = false;
async function stopAfter(effect:string) {
  if (effect !== stopAt) return;
  paused = true;
  appendFileSync(root + "/events", effect + "\n");
  await new Promise(() => {});
}
// Observe the real invocation before the scheduler acknowledges completion.
// Block this child process only after the sync has committed its imports.
if (stopAt === "seerr:import:101") {
  const invoke = workerInvoker.invoke;
  workerInvoker.invoke = (kind, operation, dependencies, input) => {
    const result = invoke(kind, operation, dependencies, input);
    if (kind === "movie_dual_write_sync") {
      void Promise.resolve(result).then(() => {
        appendFileSync(root + "/events", stopAt + "\n");
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
      }, () => {});
    }
    return result;
  };
}
const runtime = await testWorker({
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    movieServices: fixture.services,
    seerrSource: feed.source,
    onLog() {},
  }, {
    leaseMs: 250,
  });
while (repo.jobs.listExecutionJobs().some((job) => job.status !== "cancelled")) {
  if (!paused) await runtime.reconcile();
  await Bun.sleep(20);
}
await runtime.stop();
db.close();
