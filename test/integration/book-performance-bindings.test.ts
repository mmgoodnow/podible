import { expect, test } from "bun:test";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import { bookWebRouter } from "../../src/rpc/book-web-router";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { bookProviders, bookTorrent } from "../fixtures/book-providers";
import { fixture } from "../fixtures/pressure";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { MockBookTorrentClient } from "../mocks/book-torrents";

function setup(f: Awaited<ReturnType<typeof fixture>>) {
  const root = join(f.root, "books");
  mkdirSync(root);
  f.settings.libraryRoot = root;
  f.settings.agents.apiKey = "fixture";
  f.repo.settings.updateSettings(f.settings);
  const token = rpcToken(f.repo, f.user.id);
  const bookId = f.repo.catalog.createBook({ title: "Piranesi", author: "Susanna Clarke" }).id;
  const client = new MockBookTorrentClient(join(root, ".podible", "downloads"));
  const request = (spec: {language?: string; narrator?: string} = {language:"en", narrator:"Jane Reader"}) =>
    rpcContext(f.repo, token).execute(bookWebRouter.routes.requestAudioEdition, {bookId, edition: "narrated", ...spec});
  const drain = async () => {
    const tick = operationDispatcher(f.context);
    for (let turn = 0; turn < 30; turn++) if (!await tick()) return;
    throw Error("Expected a parked acquisition");
  };
  return { request, client, drain, bookId };
}

function offer(label: string, file = label) {
  return bookTorrent("Piranesi Susanna Clarke " + label + " M4B",
    "Piranesi Susanna Clarke " + file + ".m4b", Buffer.from("fixture"));
}

test("a repeated edition request never authorizes the wrong language, performance or narrator", async () => {
  await using f = await fixture();
  const { request, client, drain } = setup(f);
  const providers = bookProviders(client, () => [
    offer("English Read by Paul Smith"), offer("Spanish Read by Jane Reader"),
    offer("English GraphicAudio"), offer("English Read by Jane Reader", "English Read by Paul Smith"),
    offer("Read by Jane Reader"), offer("English Read by Jane Reader", "English"),
  ]);
  using ports = providers.ports();
  const first = await request();
  expect(first.jobId).toBeNumber();
  expect((await request()).jobId).toEqual(first.jobId);
  await drain();
  expect(providers.searches).toBe(1);
  expect(await request()).toMatchObject({status:"no_match",jobId:first.jobId});
  await drain();
  expect(providers.searches).toBe(1);
  expect(client.adds).toEqual([]);
  expect(f.db.query("SELECT id FROM lifecycle_acquisitions").all()).toHaveLength(1);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications").all()).toEqual([]);
});

test("a changed performance constraint after restart cannot authorize publication", async () => {
  await using f = await fixture();
  const { request, client, drain } = setup(f);
  using ports = bookProviders(client, () => [offer("English Read by Jane Reader")]).ports();
  const { jobId } = await request();
  await drain();
  expect(client.adds).toHaveLength(1);
  await f.reopen();
  expect(f.db.run(`UPDATE lifecycle_acquisitions SET decision_json=json_set(decision_json,'$.spec.narrator','Paul Smith')
    WHERE id=(SELECT input_json->>'$.acquisitionId' FROM operations WHERE receipt=?)`, [jobId]).changes).toBe(1);
  await expect(drain()).rejects.toThrow("Audiobook policy changed");
  expect(client.adds).toHaveLength(1);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications").all()).toEqual([]);
});

test("a second provider cannot claim an in-flight recording through another policy", async () => {
  await using f = await fixture();
  const { request, client, drain } = setup(f);
  let release = offer("English Read by Jane Reader");
  using ports = bookProviders(client, () => [release]).ports();
  const first = await request();
  await drain();
  expect(client.adds).toEqual([release.infoHash]);
  const bindings = () => f.db.query("SELECT * FROM lifecycle_source_pairs").all();
  const before = bindings();
  expect(before).toHaveLength(1);
  release = {...release, provider:"Other", url:"https://other.invalid/changed"};
  const second = await request({narrator:"Jane Reader"});
  expect(second.jobId).not.toBe(first.jobId);
  await drain();
  expect((await request({narrator:"Jane Reader"})).status).toBe("no_match");
  expect((await request()).status).toBe("importing");
  expect(bindings()).toEqual(before);
  expect(client.adds).toEqual([release.infoHash]);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications").all()).toEqual([]);
});

for (const formats of [["audio","ebook"],["ebook","audio"]] as const) {
  test("ordinary book reservations keep both formats in order " + formats.join(", "), async () => {
    await using f = await fixture();
    const {bookId, client, drain} = setup(f);
    f.repo.catalog.recordRequest(bookId, f.user.id);
    const reservations = f.repo.jobs.admit({kind:"book", bookId, formats});
    expect(reservations.all).toHaveLength(2);
    using ports = bookProviders(client, () => []).ports();
    await f.reopen();
    await drain();
    expect(f.db.query(`SELECT m.item_id FROM lifecycle_acquisition_items m
      JOIN operations o ON o.id='acquisition:'||m.acquisition_id
      WHERE m.reserved=1 AND o.status='waiting' ORDER BY m.item_id`).values())
      .toEqual([["audio:"+bookId],["ebook:"+bookId]]);
    expect(client.adds).toEqual([]);
  });
}
