import { expect, test } from "bun:test";
import { bookRankings, selection } from "../../src/media/book-ranking";
import { inspectMetainfo } from "../../src/media/metainfo";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { reservedAddId } from "../../src/media/torrent-use";
import type { TestStores } from "../fixtures/stores";
import { dispatchUntil, prepareUpgrade } from "../architecture/upgrade";
import { journeyClient } from "../fixtures/journeys";
import { fixture } from "../fixtures/pressure";
import { threeVolumes } from "../fixtures/three-volumes";

function reservedSelection(repo: TestStores, jobId: number, clientId: string, infoHash: string) {
  const job = repo.jobs.getJob(jobId)!;
  expect(repo.jobs.assertBookReservation(job)).toBe("ebook");
  expect(repo.jobs.bookReservations(job.book_id!,["ebook"]).map(row => row.job)).toEqual([jobId]);
  const run = repo.operations.get(repo.jobs.getJobExecution(jobId)!.run_id)!;
  expect(run.stage).toBe("register");
  const state = selection.parse(JSON.parse(run.state_json!));
  expect(state.book).toBe(job.book_id!);
  const { approved, adding, rankingId } = state.selection!;
  const ranking = bookRankings.read(repo.rankings,rankingId,"discovery:"+jobId,{offset:approved!.position});
  const {parts} = ranking.current.selection;
  expect(parts).toHaveLength(1);
  const part = parts[0]!;
  expect(part).toMatchObject({mediaType:"ebook",infoHash});
  expect(adding).toMatchObject({part:0,key:releaseOfferFromResult(part).key,clientId,cache:{infoHash}});
  const binding = repo.bookTorrents.get(infoHash)!;
  expect(binding).toMatchObject({book_id:job.book_id,client_id:clientId,releaseIds:[],
    root_path:adding!.rootPath,root_token:adding!.rootToken});
  const ref = {clientId,infoHash};
  expect(repo.registrations.state(ref).users.map(user => user.operationId)).toEqual([reservedAddId(ref,"book-add:ebook")]);
  return repo.registrationCache.pinned(adding!.cache,part.provider).bytes;
}

test("a manual singleton reserves its writer and exact selection before adding the torrent", async () => {
  using f = threeVolumes();
  const {jobId} = f.queue([0]);
  const adds: string[] = [];
  f.client.beforeAdd = hash => {
    expect(reservedSelection(f.repo,jobId,f.client.id,hash)).toEqual(f.parts[0]!.torrentBytes);
    expect(f.db.query("SELECT version_id FROM lifecycle_publications").all()).toEqual([]);
    expect(f.repo.bookReleases.forBook(f.book.id)).toHaveLength(0);
    adds.push(hash);
  };
  expect(await f.tick()).toBe(true);
  expect(adds).toEqual([f.hashes[0]!]);
  const editions = f.repo.assets.listManifestationsByBook(f.book.id);
  expect(editions).toHaveLength(1);
  expect(f.repo.jobs.acquisitionParts.destination(f.repo.jobs.getJob(jobId)!)).toMatchObject({
    manifestationId:editions[0]!.id, sequenceInManifestation:0,
  });
});

test("a singleton upgrade pins its writer without staging a replacement before add", async () => {
  await using f = await fixture();
  const {services,job,nativeId} = await prepareUpgrade(f,"book",false);
  const client = journeyClient(services);
  const add = client.ensureAdded.bind(client);
  const versions = () => f.db.query("SELECT id FROM lifecycle_versions ORDER BY id").values();
  const publications = () => f.db.query("SELECT version_id,status FROM lifecycle_publications ORDER BY version_id").values();
  const before = versions();
  expect(before).toHaveLength(1);
  expect(publications()).toEqual([[before[0]![0],"active"]]);
  const adds: string[] = [];
  client.ensureAdded = input => {
    const hash = inspectMetainfo(input.metainfo).infoHash;
    expect(reservedSelection(f.repo,job,client.id,hash)).toEqual(input.metainfo);
    expect(versions()).toEqual(before);
    expect(publications()).toEqual([[before[0]![0],"active"]]);
    adds.push(hash);
    return add(input);
  };
  await dispatchUntil(f,services,() => f.repo.jobs.getJobStatus(job) === "succeeded");
  expect(adds).toEqual([nativeId]);
  const after = versions();
  expect(after).toHaveLength(2);
  expect(after).toContainEqual(before[0]!);
  const replacement = after.find(([id]) => id !== before[0]![0])!;
  expect(publications()).toEqual([[replacement[0],"active"]]);
});
