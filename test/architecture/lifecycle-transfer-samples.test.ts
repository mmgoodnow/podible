import { expect, test } from "bun:test";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { bindStreams } from "../../src/runtime/rpc/streams";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { calls } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";

for (const media of ["movie", "tv"] as const) test("Live progress follows a worker-owned " + media + " transfer only for its requester", async () => {
  await using f = await fixture();
  const { root, repo, db, settings } = f;
  const app = await scenario(f, "native-transfer");
  const title = media === "movie" ? "A Fixture Film 2024 1080p" : "A Work S02E01 1080p";
  await app.present([{ media, title, path: title + ".mkv", file: "video.mkv", visible: true, incomplete: true }]);
  const id = media === "movie"
    ? (await app.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId })).request.id
    : (await app.rpc("tv.request", { tmdbId: 70, seasonNumbers: [2] })).request.entryId;
  await app.run();
  const accepted = calls(root).filter(c => c.kind === "accepted");
  expect(accepted).toHaveLength(1);
  const hash = accepted[0]!.subject;
  const { ref, location } = JSON.parse(await readFile(join(root, hash + ".json"), "utf8"));
  const directory = join(media === "movie" ? settings.movies.managedRoot : settings.tv.managedRoot,
    "downloads", location.relativePath);
  let reads = 0;
  const streams = bindStreams(db, repo.jobs, undefined, { clientId: ref.clientId, rpc: { async call(method, args) {
    reads++;
    expect(method).toBe("torrent-get");
    expect(args?.ids).toEqual([hash]);
    return { torrents: [{ hashString: hash, labels: [media === "movie" ? "Podible Movies" : "Podible TV"],
      downloadDir: directory, status: 4, leftUntilDone: 50, sizeWhenDone: 100, rateDownload: 5, error: 0, errorString: "" }] };
  } } });
  const stop = new AbortController();
  const open = (user: number | "reader") => streams.transfer(
    repo.identity.getSessionByTokenHash(hashSessionToken(rpcToken(repo, user)))!, { media, id }, stop.signal);
  try {
    expect(open("reader")).toBe("forbidden");
    expect(reads).toBe(0);
    const feed = open(f.user.id);
    if (typeof feed === "string") throw Error(feed);
    const sample = await feed[Symbol.asyncIterator]().next();
    expect(sample.value).toEqual({ sample: { bytesDone: 50, sizeBytes: 100, bytesPerSecond: 5, etaSeconds: 10 } });
    expect(reads).toBe(1);
  } finally { stop.abort(); }
}, 30_000);
