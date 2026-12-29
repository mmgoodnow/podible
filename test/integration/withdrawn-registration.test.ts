import { expect, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { albumOffers, albumRequest } from "../fixtures/album-family/lifecycle";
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

test("a registered ordered destination settles an interrupted add after the last withdrawal", async () => {
  await using f = await fixture();
  const app = await scenario(f, "withdraw-ordered", true);
  await app.tones(2);
  await app.present(albumOffers.map((offer, index) => ({...offer, media:"audio", file:"part"+(index+1)+".m4b"})));
  const {requestId,acquisitionId} = await app.rpc("items.request",albumRequest);
  await app.run("crash");
  expect(app.count("accepted")).toBe(1);
  await app.rpc("items.withdraw",{requestId});
  await app.run();
  await app.run();
  expect(app.count("add-request")).toBe(1);
  expect(app.active()).toEqual([]);
  expect(app.notices()).toBe(0);
  expect(app.sql("SELECT id,status FROM lifecycle_acquisitions")).toEqual([[acquisitionId,"cancelled"]]);
  expect(app.sql("SELECT acquisition_id FROM lifecycle_acquisition_transfers")).toEqual([[acquisitionId]]);
}, 20_000);
