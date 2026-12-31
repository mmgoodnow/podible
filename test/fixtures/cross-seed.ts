import { traceFixture } from "./engine-history";
import { storeVideo } from "./video-state";
import { forMovieAdmission, forStateWrite } from "./inputs";
import { finishFixtureVideo } from "./pressure";
import { queueMovieAcquisition } from "../../src/movies/service";
import { publishFixtureMovie } from "./movie-publication";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { randomUUID } from "node:crypto";
import { openDatabase } from "../../src/db";
import { testStores } from "./stores";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { fixtureMovie, fixtureFacts } from "../fixtures/movie-services";
import { crossSeedCommandSchema } from "../../src/media/cross-seed-state";

// Minimal published movie for synchronous scope, policy and command checks.
export async function fixture(cancelAcquisition=false) {
  const original = "abcdefgh";
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "podible-cross-seed-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(traceFixture(db)), settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root; repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reuse", username: "reuse", isAdmin: true });
  const request = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
  const acquisition = queueMovieAcquisition(forMovieAdmission(repo), request.targetId, "initial").acquisition;
  await prepareVideoStorage(forStateWrite(repo), path.join(root, "objects"));
  const fileId = randomUUID(), relativePath = `files/${fileId.slice(0, 2)}/${fileId}.mkv`;
  const canonical = path.join(root, "objects", relativePath);
  await fs.mkdir(path.dirname(canonical), { recursive: true }); await fs.writeFile(canonical, original, { mode: 0o444 });
  const version = storeVideo(repo.movies, acquisition.id, fixtureFacts(), [{ id: fileId, relativePath, sizeBytes: original.length, probe: {} }]);
  publishFixtureMovie(repo.movies, request.targetId, version, repo.movies.target(request.targetId)!.revision);
  finishFixtureVideo(repo, "movie", acquisition.id, cancelAcquisition ? "cancelled" : "done");
  const command = crossSeedCommandSchema.parse({
    operationId: randomUUID(), scope: { media: "movie", targetId: request.targetId }, releaseId: 1,
    policy: { minimumReuseRatio: 0.4, maximumExtraBytes: 8 },
  });
  return { db, repo, command, canonical, version,
    cleanup: async () => { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}
