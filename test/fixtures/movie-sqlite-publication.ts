import { Database } from "bun:sqlite";
import { rename } from "node:fs/promises";
import path from "node:path";
import { acquireMovie } from "../fixtures/acquisition-plans";
import { testStores } from "./stores";
import { createFixtureMovieServices } from "./movie-services";

// No journal or provider credentials. Each process starts with an empty client.
const [root, id, offer] = Bun.argv.slice(2);
using db = new Database(path.join(root, "app.sqlite"));
const repo = testStores(db);
const fixture = createFixtureMovieServices(root);
fixture.addOffer(offer, 1920);
fixture.services.library.verify = async () => {
  await Bun.write(path.join(root, "pending"), JSON.stringify(fixture.stats));
  await rename(path.join(root, "pending"), path.join(root, "verifying"));
  await Bun.sleep(30_000);
  throw new Error("Expected termination during Plex verification");
};
await acquireMovie({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services },
  repo.jobs.getJob(Number(id))!, fixture.services);
