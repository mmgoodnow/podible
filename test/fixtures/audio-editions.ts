import { rpcContext } from "./rpc";
import { Usage, type ModelProvider, type ModelRequest } from "@openai/agents-core";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import type { AudioEdition } from "../../src/library/audio-editions";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { DOWNLOAD_STALL_MS } from "../../src/media/download-lifecycle";
import { openDatabase } from "../../src/db";
import { testStores } from "./stores";
import { appRouter } from "../../src/trpc";
import { testWorker } from "../fixtures/native-worker";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { startMockTorznab } from "../mocks/torznab";

export const query = "Piranesi Susanna Clarke";
export const releases = [
  { id: "drama1", name: "part1.mp3", title: `${query} GraphicAudio Part 1 of 2 MP3` },
  { id: "drama2", name: "part2.mp3", title: `${query} GraphicAudio Part 2 of 2 MP3` },
  { id: "reading", name: "reading.mp3", title: `${query} Read by Jane Reader MP3` },
];

export function matching(prompt: string, edition: AudioEdition, titles: string[], copies?: string[][]) {
  const index = (title: string) => Number(prompt.split("\n").find((line) => line.includes(`| ${title} |`))?.split("|")[1]);
  return { selections: [{ audioEdition: edition, parts: titles.map(index), matchingIndexes: copies?.map(group => group.map(index)) }],
    confidence: 0.99, reason: "Fixture performance evidence" };
}

export async function fixture(reply: (prompt: string) => unknown, options: { stalled?: string; badImport?: string; copies?: string[] } = {}) {
  const audio = Bun.spawnSync(["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "sine=frequency=220:duration=0.3",
    "-c:a", "libmp3lame", "-f", "mp3", "pipe:1"]);
  if (audio.exitCode !== 0) throw new Error(`Fixture audio encoding failed: ${audio.stderr}`);
  const audioBytes = audio.stdout;
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "book-audio-editions-")));
  const db = openDatabase(path.join(root, "domain.sqlite"));
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.libraryRoot = path.join(root, "library");
  settings.polling.rtorrentMs = 500;
  settings.agents.apiKey = "never-expose-fixture-key";
  settings.agents.editionPreference = "global preference must not appear";
  const offers = [...releases, ...(options.copies ?? []).map((title, i) => ({ id: `copy${i}`, name: `copy${i}.mp3`, title }))];
  const torrents = Object.fromEntries(offers.map(({ id, name }) => [id,
    bookTorrentMetainfo(id === options.badImport ? "readme.txt" : name, audioBytes)]));
  const torznab = startMockTorznab({ results: offers.map(({ id, title }) => ({ title, torrentId: id, size: audioBytes.length })), torrents });
  settings.torznab = [{ name: "fixture", baseUrl: torznab.baseUrl, apiKey: "never-expose-indexer-key" }];
  repo.settings.updateSettings(settings);
  const prompts: string[] = [];
  const modelProvider: ModelProvider = { getModel: () => ({
    async getResponse(request: ModelRequest) {
      const prompt = JSON.stringify(request.input).replaceAll("\\n", "\n");
      const selection = !prompt.includes("Required audiobook performance")
        ? { primaryQuery: query, alternateQuery: null }
        : (prompts.push(prompt), reply(prompt));
      return { usage: new Usage(), output: [{ type: "message", role: "assistant", status: "completed",
        content: [{ type: "output_text", text: JSON.stringify(selection) }] }] };
    }, async *getStreamedResponse() { throw new Error("Unexpected streaming"); },
  }) };
  const torrentClient = new MockBookTorrentClient(path.join(settings.libraryRoot, ".podible", "downloads"));
  const book = repo.catalog.createBook({ title: "Piranesi", author: "Susanna Clarke" });
  const reader = repo.identity.upsertUser({ provider: "local", providerUserId: "edition-reader", username: "edition-reader", isAdmin: false });
  repo.identity.createSession(reader.id, hashSessionToken("edition-reader"), null, "browser");
  const context = { db, bookTorrentClient: torrentClient };
  const caller = appRouter.createCaller(rpcContext(repo, "edition-reader", { bookTorrentClient: torrentClient }));
  const anonymous = appRouter.createCaller(rpcContext(repo, undefined, { bookTorrentClient: torrentClient }));
  const logs: string[] = [];
  const runtime = await testWorker({ ...context, getSettings: () => repo.settings.ensureSettings(), modelProvider, onLog: (line) => logs.push(line),
    crossSeedAdapters: { client: () => torrentClient, fetchMetainfo: async offer => torrents[offers.find(o => o.title === offer.title)!.id]! } });

  async function complete(id: string) {
    const record = torrentClient.records.get(infoHashFromTorrentBytes(torrents[id]!))!;
    const file = record.files[0]!.path;
    if (options.stalled === id) {
      // A tracker warning alone isn't a stall. Simulate a full interval without progress.
      record.snapshot.message = "private tracker error";
      const inspect = torrentClient.inspect.bind(torrentClient);
      let elapsed = 0;
      torrentClient.inspect = async ref => {
        const snapshot = await inspect(ref);
        if (snapshot !== record.snapshot) return snapshot;
        const observedAt = new Date(Date.parse(snapshot.observedAt) + elapsed).toISOString();
        elapsed += DOWNLOAD_STALL_MS;
        return { ...snapshot, observedAt };
      };
      return;
    }
    await mkdir(path.dirname(file), { recursive: true });
    await writeFile(file, audioBytes);
    Object.assign(record.snapshot, { complete: true, state: "seeding", bytesDone: audioBytes.length });
  }
  async function until(check: () => boolean | Promise<boolean>) {
    const deadline = Date.now() + 6000;
    while (!(await check())) {
      if (Date.now() >= deadline) throw new Error(`Timed out waiting for audiobook acquisition:\n${logs.slice(-30).join("\n")}`);
      await runtime.reconcile();
      await Bun.sleep(30);
    }
  }
  async function observing(jobId:number) {
    const run = repo.jobs.getJobExecution(jobId)!.run_id;
    await until(() => {
      const operation = repo.operations.get(run);
      return operation?.status === "waiting" && operation.stage === "observe-transfer";
    });
  }
  async function published(edition:AudioEdition, jobId:number) {
    await until(async () => repo.jobs.getJobStatus(jobId) === "succeeded" && (await status(edition)).status === "ready");
  }
  const params = { bookId: book.id };
  const status = async (edition: AudioEdition) => (await caller.book.audioEditionRequests(params)).requests.find((entry) => entry.edition === edition)!;
  const queue = (edition: AudioEdition) => caller.book.requestAudioEdition({ ...params, edition });
  const playback = async () => {
    const detail = await caller.library.get(params);
    if (!("book" in detail)) throw Error("Expected book detail");
    return detail.book.playback;
  };
  return { db, repo, reader, book, caller, anonymous, params, status, queue, playback, complete, until, observing, published, prompts, torrentClient, torrents,
    async close() { await runtime.stop(); torznab.stop(); db.close(); await rm(root, { recursive: true, force: true }); } };
}
