import { expect, test } from "bun:test";
import { threeVolumes } from "../fixtures/three-volumes";

test("a manual singleton reserves its writer's edition before adding the torrent", async () => {
  using f = threeVolumes();
  const {jobId} = f.queue([0]);
  let reserved: number | undefined;
  f.client.beforeAdd = () => {
    const rows = f.db.query<{id:number; acquisition_key:string},[]>(
      "SELECT id,acquisition_key FROM manifestation_keys").all();
    expect(rows).toHaveLength(1);
    expect(rows[0]!.acquisition_key).toStartWith(`acquire:${jobId}:ebook:0:`);
    reserved = rows[0]!.id;
    expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
  };
  expect(await f.tick()).toBe(true);
  expect(reserved).toBeDefined();
  expect(f.repo.acquisitionParts.destination(f.repo.getJob(jobId)!)).toMatchObject({
    manifestationId:reserved, sequenceInManifestation:0,
  });
  expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(1);
});
