import { processJob as dispatch } from "../../src/worker/dispatcher";
import { appendFileSync } from "node:fs";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { testWorker } from "./native-worker";
import { createFixtureMovieServices } from "./movie-services";
import { createFixtureSeerrSource, seerrRequest } from "./seerr";

const [root, stopAt = ""] = process.argv.slice(2);
const db = new Database(`${root}/app.sqlite`);
initializeApplication(db);
db.exec("CREATE TABLE IF NOT EXISTS fixture_seerr_calls (kind TEXT)");
const repo = new BooksRepo(db);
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
const runtime = await testWorker({
    repo,
    getSettings: () => repo.getSettings(),
    movieServices: fixture.services,
    seerrSource: feed.source,
    onLog() {},
  }, {
    leaseMs: 250,
    async processJob(ctx,job) {
      const result = await dispatch(ctx,job);
      if (job.type === "movie_dual_write_sync") await stopAfter("seerr:import:101");
      return result;
    },
  });
while (repo.listExecutionJobs().some((job) => job.status !== "cancelled")) {
  if (!paused) await runtime.reconcile();
  await Bun.sleep(20);
}
await runtime.stop();
db.close();
