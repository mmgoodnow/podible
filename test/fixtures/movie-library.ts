import { forMovieAdmission } from "./inputs";
import { videoProviders } from "./video-providers";
import { admittedJob } from "./jobs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { testStores } from "./stores";
import { defaultSettings } from "@podible/application/settings";
import { application } from "./application";
import { createFixtureMovieServices, fixtureMovie } from "./movie-services";

export async function movieLibrary(requestedPolicy = policy, store: "converted" | "fresh" = "fresh") {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-acquire-")),
  );
  const file = path.join(root, "app.sqlite");
  const db = application(file, store);
  const repo = testStores(db);
  const settings = defaultSettings();
  settings.movies = {
    ...settings.movies,
    managedRoot: root,
    plexViewPath: "/data/views/plex/movies",
  };
  repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({
    provider: "local",
    providerUserId: "movie",
    username: "requester",
    isAdmin: false,
  });
  const request = repo.movies.request(user.id, fixtureMovie, requestedPolicy);
  const fixture = createFixtureMovieServices(root);
  const context = {
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    onLog: () => {},
    movieServices: fixture.services,
  };
  const enqueue = (reason: "initial" | "upgrade" = "initial", maxAttempts = 1) =>
    admittedJob(repo.jobs, queueMovieAcquisition(forMovieAdmission(repo), request.targetId, reason), { maxAttempts }).acquisition;
  return {
    root,
    db,
    repo,
    fixture,
    providers: () => videoProviders({movie:fixture.services}),
    user,
    request,
    context,
    enqueue,
    close: async () => {
      db.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}
