import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { application } from "./application";
import { createFixtureMovieServices, fixtureMovie } from "./movie-services";

export async function movieLibrary(requestedPolicy = policy, store: "converted" | "fresh" = "fresh") {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-acquire-")),
  );
  const file = path.join(root, "app.sqlite");
  const db = application(file, store);
  const repo = new BooksRepo(db);
  const settings = defaultSettings();
  settings.movies = {
    ...settings.movies,
    managedRoot: root,
    plexViewPath: "/data/views/plex/movies",
  };
  repo.updateSettings(settings);
  const user = repo.identity.upsertUser({
    provider: "local",
    providerUserId: "movie",
    username: "requester",
    isAdmin: false,
  });
  const request = repo.movies.request(user.id, fixtureMovie, requestedPolicy);
  const fixture = createFixtureMovieServices(root);
  const context = {
    repo,
    getSettings: () => repo.getSettings(),
    onLog: () => {},
    movieServices: fixture.services,
  };
  const enqueue = (reason: "initial" | "upgrade" = "initial", maxAttempts = 1) =>
    repo.movies.startAcquisition(
      request.targetId,
      reason,
      (id) =>
        repo.createJob({
          type: "movie_acquire",
          payload: { acquisitionId: id },
          maxAttempts,
        }).id,
    ).acquisition;
  return {
    root,
    db,
    repo,
    fixture,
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
