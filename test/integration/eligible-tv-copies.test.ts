import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { probeVideo } from "../../src/media/probe-video";
import { fixtureServices } from "../fixtures/tv-services";
import { expect, spyOn, test } from "bun:test";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { alternateEncoding, calls, external, sourceRow, type Offering } from "../architecture/lifecycle-client";
import { scenario } from "../architecture/lifecycle-library";
import { fixture } from "../fixtures/pressure";

test("ineligible optional copies cannot poison a valid TV primary selection", async () => {
  await using f = await fixture();
  const app = await scenario(f,"eligible-tv-copies");
  const title = "A Work S01E01 1080p WEB";
  const primary: Offering = { media:"tv", title, path:title+".mkv", file:"video.mkv" };
  const oversized = { ...alternateEncoding(f.root,primary), provider:"Too large" };
  const other = { ...primary, provider:"Other episode", title:title.replace("E01","E02"), path:"A Work S01E02 1080p WEB.mkv" };
  const allowed = sourceRow(f.root,primary);
  f.settings.tv.maximumReleaseBytes = allowed.sizeBytes!;
  f.repo.settings.updateSettings(f.settings);
  const request = f.repo.tv.request(f.user.id, app.tv.entry(), defaultVideoQualityPolicy, ["tvdb:7001"]);
  f.repo.jobs.admit({kind:"tv",requestId:request.requestId,reason:"initial",seasons:true});
  await app.present([oversized,other,primary,{...primary,provider:"Mirror"}]);
  await app.run();
  expect(app.active()).toEqual(["tv:"+request.targetId+":"+request.episodeIds[0]]);
  expect(calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject)).toEqual([allowed.infoHash!]);
  expect(app.count("add-request")).toBe(1);
  expect(f.repo.tv.missingEpisodes(request.requestId)).toEqual([]);
});

test.each(["tracker","storage","unknown","foreign","partial"] as const)("a completed episode requires healthy local bytes and matching custody despite %s evidence", async fault => {
  await using f = await fixture();
  const app = await scenario(f,"tv-source-health");
  const title = "A Work S01E01 1080p WEB";
  await app.present([{ media:"tv", title, path:title+".mkv", file:"video.mkv" }]);
  const request = f.repo.tv.request(f.user.id,app.tv.entry(),defaultVideoQualityPolicy,["tvdb:7001"]);
  f.repo.jobs.admit({kind:"tv",requestId:request.requestId,reason:"initial",seasons:true});
  const tvServices = fixtureServices(f.settings.tv.managedRoot).services;
  tvServices.probe = probeVideo;
  tvServices.library.verify = async () => true;
  let observed = 0;
  using network = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected external request"));
  using ports = external(f.root,"finish",client => {
    const inspect = client.inspect.bind(client);
    client.inspect = async (...args) => {
      const row = await inspect(...args);
      observed++;
      if (fault === "foreign") return {...row, location:{...row.location, relativePath:"foreign"}};
      if (fault === "partial") return {...row, complete:false, state:"downloading", bytesDone:1};
      return {...row, errorKind:fault, message:"Diagnostic attached to transfer"};
    };
    return client;
  });
  const tick = operationDispatcher({...f.context,tvServices,downloadNetworkAvailable:async()=>true});
  if (fault === "foreign") await expect(tick()).rejects.toThrow(/identity|location|layout|registration/);
  else for(let i=0; i<10 && await tick(); i++) {}
  expect(observed).toBeGreaterThan(0);
  expect(app.active()).toEqual(fault === "tracker" ? ["tv:"+request.targetId+":"+request.episodeIds[0]] : []);
  expect(network).not.toHaveBeenCalled();
});
