import { expect, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";
import { presentFeed, type Offering } from "../architecture/lifecycle-client";
import { worker } from "../architecture/lifecycle-probes";

test("an actual failed RSS download can trigger bounded recovery search, never a periodic search", async () => {
  await using f = await fixture();
  const app = await scenario(f,"movie-feed-stall");
  const title = "A Fixture Film 2024 1080p WEB";
  const stalled: Offering = {media:"movie",title,path:title+".mkv",file:"video.mkv",incomplete:true,visible:false};
  await app.present([stalled]);
  await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  await app.run();
  expect(app.count("accepted")).toBe(0);
  expect(app.count("search")).toBe(1);
  await presentFeed(f.root,"movie",[stalled]);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.count("search")).toBe(1);
  await app.present([stalled,{...stalled,incomplete:false,visible:true,path:title+" replacement.mkv"}]);
  await worker(f.root,"finish",Date.now()+86_400_000);
  await worker(f.root,"finish",Date.now()+86_401_000);
  expect(app.count("search")).toBe(2);
  expect(app.count("accepted")).toBe(2);
  expect(app.active()).toHaveLength(1);
},20_000);
