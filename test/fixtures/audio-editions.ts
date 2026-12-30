import { operationRow } from "./operation-row";
import { setSystemTime } from "bun:test";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { journal } from "@podible/lifecycle/engine-journal";
import { hashSessionToken } from "../../src/auth";
import type { AudioEdition } from "../../src/library/audio-editions";
import { openDatabase } from "../../src/db";
import { appRouter } from "../../src/trpc";
import { restore } from "../../src/runtime/lifecycle-session";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { bookProviders, bookTorrent } from "./book-providers";
import { rpcContext } from "./rpc";
import { testStores } from "./stores";

export const query = "Piranesi Susanna Clarke";
export const releases = [
  { id: "drama1", title: `${query} GraphicAudio Part 1 of 2 MP3` },
  { id: "drama2", title: `${query} GraphicAudio Part 2 of 2 MP3` },
  { id: "reading", title: `${query} Read by Jane Reader MP3` },
];
const samples: Buffer[] = [];
function sample(index: number) {
  if (!samples[index]) {
    const audio = Bun.spawnSync(["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i",
      "sine=frequency="+(220+55*index)+":duration="+(index===1 ? 1.5 : 0.3), "-c:a", "libmp3lame", "-f", "mp3", "pipe:1"]);
    if (audio.exitCode !== 0) throw new Error(`Fixture audio encoding failed: ${audio.stderr}`);
    samples[index]=audio.stdout;
  }
  return samples[index]!;
}

export async function fixture(options: { badImport?: string; copies?: string[]; filenames?:Record<string,string>; onlyCopies?:boolean; mirrors?:Record<string,string> } = {}) {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "book-audio-editions-")));
  const db = openDatabase(path.join(root, "domain.sqlite"));
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.libraryRoot = path.join(root, "library");
  await mkdir(settings.libraryRoot);
  settings.polling.rtorrentMs = 500;
  settings.agents.apiKey = "never-expose-fixture-key";
  settings.agents.editionPreference = "global preference must not appear";
  repo.settings.updateSettings(settings);
  const offers = [...(options.onlyCopies ? [] : releases), ...(options.copies ?? []).map((title, i) => ({ id: `copy${i}`, title }))];
  const parts = Object.fromEntries(offers.map(({ id, title }, i) => {
    const mirror = options.mirrors?.[id];
    const bytes = sample(mirror ? offers.findIndex(o=>o.id===mirror) : i);
    const release = bookTorrent(title, (options.filenames?.[id] ?? title)+".mp3", bytes);
    if (mirror) release.provider="Other tracker";
    return [id, {bytes, release}];
  }));
  function discover(id:string,title:string) {
    const bytes=sample(Object.keys(parts).length);
    parts[id]={bytes,release:bookTorrent(title,title+".mp3",bytes)};
  }
  const torrentClient = new MockBookTorrentClient(path.join(settings.libraryRoot, ".podible", "downloads"));
  const io = bookProviders(torrentClient, () => Object.values(parts).map(p => p.release));
  const book = repo.catalog.createBook({ title: "Piranesi", author: "Susanna Clarke" });
  const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "edition-reader", username: "edition-reader", isAdmin: false });
  repo.identity.createSession(reader.id, hashSessionToken("edition-reader"), null, "browser");
  const caller = appRouter.createCaller(rpcContext(repo, "edition-reader", { bookTorrentClient: torrentClient }));
  const anonymous = appRouter.createCaller(rpcContext(repo, undefined, { bookTorrentClient: torrentClient }));
  const hash = (id:string) => parts[id]!.release.infoHash;
  const file = (id:string) => torrentClient.records.get(hash(id))!.files[0]!.path;
  const op = (jobId:number) => repo.operations.get(operationRow(repo.db, jobId)!.id)!;
  const source = (jobId:number) => op(jobId).id.slice("acquisition:".length);
  const state = (jobId:number) => restore(source(jobId),journal(db,source(jobId)).read()).state;
  const inspected = (jobId:number,id:string) => state(jobId).inspections.some(i=>i.transfer==="torrent:"+torrentClient.id+":"+hash(id));

  async function complete(id: string) {
    const record = torrentClient.records.get(hash(id))!;
    const bytes = parts[id]!.bytes;
    await mkdir(path.dirname(file(id)), { recursive: true });
    await writeFile(file(id), options.badImport===id ? Buffer.alloc(bytes.length) : bytes);
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: bytes.length });
  }
  async function tick() {
    using ports=io.ports();
    return await operationDispatcher({db,getSettings:()=>repo.settings.ensureSettings()})();
  }
  async function until(check: () => boolean | Promise<boolean>, expectedFailure?: RegExp) {
    for (let n = 0; n < 60; n++) {
      if (await check()) return;
      try {
        if (await tick()) continue;
      } catch (error) {
        if (!expectedFailure?.test(String(error))) throw error;
      }
      const [next] = db.query("SELECT min(due_ms) FROM operations WHERE kind='acquisition' AND status IN ('ready','waiting')").values().flat();
      if (!next) break;
      setSystemTime(Math.max(Date.now(),Number(next)+1));
    }
    if (await check()) return;
    throw new Error("Audiobook did not reach expected state: "+JSON.stringify(db.query("SELECT id,status,stage,state_json FROM operations WHERE kind='acquisition'").all()));
  }
  async function observing(jobId:number) {
    await until(() => op(jobId).status==="waiting" && state(jobId).wakes.some(w=>w.why==="transfer-poll"));
  }
  async function published(edition:AudioEdition, jobId:number) {
    await until(async () => op(jobId).status==="done" && (await status(edition)).status === "ready");
  }
  const params = { bookId: book.id };
  const status = async (edition: AudioEdition) => (await caller.book.audioEditionRequests(params)).requests.find((entry) => entry.edition === edition)!;
  const queue = (edition: AudioEdition) => caller.book.requestAudioEdition({ ...params, edition });
  const playback = async () => {
    const detail = await caller.library.get(params);
    if (!("book" in detail)) throw Error("Expected book detail");
    return detail.book.playback;
  };
  return { db, repo, reader, book, caller, anonymous, params, status, queue, playback, complete, until, tick, observing, published,
    hash, file, state, op, source, inspected, parts, io, torrentClient, discover,
    async close() { setSystemTime(); db.close(); await rm(root, { recursive: true, force: true }); } };
}
