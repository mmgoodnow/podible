import { reconcileFixtureView, storeVideo, finishVideo, stageVideo } from "../fixtures/video-state";
import { forMovieAdmission } from "../fixtures/inputs";
import { queueMovieAcquisition } from "../../src/movies/service";
import { expect, test } from "bun:test";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import {
  mkdtemp,
  realpath,
  writeFile,
  readFile,
  readlink,
  rm,
} from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { application } from "../fixtures/application";
import { testStores } from "../fixtures/stores";
import { initializeManagedContent } from "../../src/media/library-view";
import { movieViewEntries } from "../../src/movies/publication";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { factsFromVideoProbe } from "@podible/video/facts";
import { fixtureFacts, fixtureMovie } from "../fixtures/movie-services";

test.each(["fresh", "converted"] as const)("movie views give each profile distinct links to its shared files (%s)", async storage => {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "movie-profiles-")));
  try {
    using db = application(path.join(root, "app.sqlite"), storage);
    const repo = testStores(db);
    const movies = repo.movies;
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "profiles", username: "tester", isAdmin: false });
    const initial = movies.request(user.id, fixtureMovie, policy);
    const roots = { contentRoot: path.join(root, "objects"), viewRoot: path.join(root, "view"), serverViewRoot: "/plex" };
    await initializeManagedContent(roots.contentRoot);
    const files = ["first.mkv", "second.mp4"].map(relativePath => ({ id: relativePath, relativePath, sizeBytes: 5, probe: {} }));
    for (const file of files) await writeFile(path.join(roots.contentRoot, file.relativePath), "movie");
    const start = (targetId: number) => queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
    const source = start(initial.targetId);
    const versionId = storeVideo(movies, source.id, fixtureFacts(), files);
    publishFixtureMovie(movies, initial.targetId, versionId, 0);
    finishVideo(movies, source.id);

    const { targetId } = movies.request(user.id, fixtureMovie, { ...policy, preferredCodecs: ["h264"] });
    expect(targetId).not.toBe(initial.targetId);
    const publisher = start(targetId);
    movies.decision(publisher.id, { reusedVersionId: versionId });
    stageVideo(movies, targetId, versionId, publisher.id);
    const entries = movieViewEntries(movies, roots);
    expect(entries).toHaveLength(4);
    expect(new Set(entries.map(entry => entry.relativePath)).size).toBe(4);
    expect(new Set(entries.map(entry => entry.contentPath)).size).toBe(2);
    await reconcileFixtureView(movies, roots);
    for (const entry of entries) {
      const link = path.join(roots.viewRoot, entry.relativePath);
      expect(await realpath(link)).toBe(entry.contentPath);
    }
    const old = entries.find(entry => entry.itemIds.includes("movie:" + initial.targetId))!;
    const remainingPath = path.join(roots.viewRoot, old.relativePath);
    db.query("DELETE FROM lifecycle_publications WHERE item_id=? AND status='active'").run("movie:" + initial.targetId);
    let checks = 0;
    await expect(reconcileFixtureView(movies, roots, () => {
      if (++checks > 1) throw new Error("cancelled cleanup");
    })).rejects.toThrow("cancelled cleanup");
    expect(await readFile(remainingPath, "utf8")).toBe("movie");
    await reconcileFixtureView(movies, roots);
    await expect(readlink(remainingPath)).rejects.toThrow();
    expect(await readFile(old.contentPath, "utf8")).toBe("movie");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("movie probe keeps unknown language/HDR unknown and ignores cover-art video streams", () => {
  const claims = {
    identityVerified: true,
    source: "web" as const,
    cut: "theatrical",
    proper: false,
  };
  const facts = factsFromVideoProbe(
    {
      streams: [
        {
          codec_type: "video",
          codec_name: "mjpeg",
          width: 600,
          height: 900,
          disposition: { attached_pic: 1 },
        },
        { codec_type: "video", codec_name: "hevc", width: 1920, height: 800 },
        { codec_type: "audio", codec_name: "aac" },
      ],
    },
    claims,
  );
  expect(facts.width).toBe(1920);
  expect(facts.audioLanguages).toEqual(["und"]);
  expect(facts.dynamicRange).toBeNull();
  expect(
    factsFromVideoProbe(
      { streams: [{ codec_type: "video", color_transfer: "smpte2084" }] },
      claims,
    ).dynamicRange,
  ).toBe("hdr");
});
