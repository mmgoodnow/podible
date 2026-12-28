import { expect, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";

// Kill the real dispatcher after the client accepts the torrent, before the
// receipt is committed. Withdrawal must still win on the next admission.
for (const media of ["movie", "tv"] as const) test(media+" withdrawal settles an unacknowledged add without publishing or resubmitting", async () => {
  await using f = await fixture();
  const app = await scenario(f,"withdraw-"+media);
  const title = (media === "movie" ? "A Fixture Film 2024" : "A Work S02E01") + " 1080p WEB";
  await app.present([{media,title,path:title+".mkv",file:"video.mkv"}]);
  const {request} = media === "movie"
    ? await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId})
    : await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[2]});
  await app.run("crash");
  expect(app.count("accepted")).toBe(1);
  await app.rpc(media === "movie" ? "requests.withdraw" : "tv.withdraw",{
    requestId:media === "movie" ? request.id : request.requestId,
  });
  await app.run();
  await app.run();
  expect(app.count("add-request")).toBe(1);
  expect(app.count("plex")).toBe(0);
  expect(app.active()).toEqual([]);
  expect(app.sql("SELECT status FROM lifecycle_acquisitions")).toEqual([["cancelled"]]);
  expect(app.sql("SELECT count(*) FROM lifecycle_transfers")).toEqual([[1]]);
}, 20_000);
