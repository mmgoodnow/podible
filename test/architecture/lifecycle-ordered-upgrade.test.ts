import { expect, spyOn, test } from "bun:test";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { LifecycleStore } from "@podible/lifecycle/store";
import { fixture } from "../fixtures/pressure";
import { albumCatalog, albumOffers, albumRequest } from "../fixtures/album-family/lifecycle";
import type { Offering } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";

test("A registered family replaces its ordered files only after verifying the complete upgrade", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  const app = await scenario(f,"ordered-upgrade",true);
  await app.tones(2);
  const live = albumOffers.map(o => ({
    title:o.title.replace("Sunburst","Sunburst Live"),path:o.path.replace("Sunburst","Sunburst Live"),
  }));
  const originals:Offering[] = live.map((o,index) => {
    const file = "part"+(index+1)+".mp3";
    const mp3 = Bun.spawnSync(["ffmpeg","-v","error","-nostdin","-i",join(f.root,"part"+(index+1)+".m4b"),join(f.root,file)]);
    if (mp3.exitCode!==0) throw Error(mp3.stderr.toString());
    return {media:"audio",file,title:o.title.replace("M4B","MP3"),path:o.path.replace(".m4b",".mp3")};
  });
  const upgrades:Offering[] = live.map((o,index) => ({...o,media:"audio",file:"part"+(index+1)+".m4b"}));
  const item = albumCatalog.items[0].id;
  const files = () => new LifecycleStore(f.db).reuseFiles([item]).get(item)!;
  const owners = () => app.sql("SELECT publisher_id FROM lifecycle_publications WHERE status='active'").flat();
  await app.present(originals);
  const request = await app.rpc("items.request",albumRequest);
  await app.run();
  expect(owners()).toEqual([request.acquisitionId]);
  const before = files();
  expect(before).toHaveLength(2);
  await app.present([...originals.map(o=>({...o,visible:false})),...upgrades]);
  const upgrade = await app.rpc("items.upgrade",{requestId:request.requestId});
  expect(upgrade.acquisitionId).toBeString();
  expect(upgrade.acquisitionId).not.toBe(request.acquisitionId);
  await app.run("crash");
  expect(files()).toEqual(before);
  expect(owners()).toEqual([request.acquisitionId]);
  await app.run();
  // The catalog id and the format are opaque to the host. The next
  // acquisition must see the last verified extent from the earlier run.
  const extent = f.db.query(`SELECT c.value -> '$.extent' FROM lifecycle_engine_events e
    JOIN json_each(e.decision,'$.changes') c WHERE e.acquisition_id=? AND c.value ->> '$.kind'='set-extent'
    ORDER BY e.turn DESC LIMIT 1`).values(request.acquisitionId)[0]?.[0];
  expect(typeof extent).toBe("string");
  const restored = f.db.query(`SELECT facts -> '$.extents' FROM lifecycle_engine_events
    WHERE acquisition_id=? AND turn=0`).values(upgrade.acquisitionId)[0]?.[0];
  expect(JSON.parse(String(restored))).toContainEqual(JSON.parse(String(extent)));
  expect(owners()).toEqual([upgrade.acquisitionId]);
  const after = files();
  expect(after).toHaveLength(2);
  for (const [i,file] of after.entries()) {
    expect(await readFile(file.path)).toEqual(await readFile(join(f.root,upgrades[i]!.file)));
    expect(await readFile(before[i]!.path)).toEqual(await readFile(join(f.root,originals[i]!.file)));
  }
  expect(app.count("accepted")).toBe(4);
  expect(app.notices()).toBe(1);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,after});
},45_000);
