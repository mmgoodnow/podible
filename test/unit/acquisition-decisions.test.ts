import { forBookSearch, forRegisterBookDownload, forStateRead, forStateTransaction } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import bencode from "bencode";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { registerBookDownload } from "../fixtures/register-book";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { bestReusableVersion } from "../../src/worker/video-publication";
import { recoveryProbes } from "../../src/tv/acquisition-input";
import { CandidateHistory } from "@podible/engine/choices";
import { selectionCheckpoint } from "../../src/worker/selection";
import { RejectedRelease } from "@podible/engine/acquisition";
import { Database } from "bun:sqlite";
import { Usage, type ModelProvider, type ModelRequest } from "@openai/agents-core";
import { agentUsagePrometheus, withAgentUsageAccounting } from "../../src/agent-usage";
import { initializeApplication } from "../../src/db";
import { selectManualImportPaths, selectSearchCandidates } from "../../src/library/agents";
import type { DecisionsTransport } from "../../src/media/decisions";
import { createMovieDecider } from "../../src/movies/agents";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { createTvDecider } from "../../src/tv/agents";
import type { TvEntry, TvEpisode } from "../../src/tv/types";
import { processImportJob } from "../fixtures/acquisition-plans";
import { fixtureFacts, fixtureMovie } from "../fixtures/movie-services";

test("a resumed approval cannot be transplanted to a different ranking or transfer member", () => {
  const history = new CandidateHistory([]);
  const selected = {position:0,key:"release",rankingId:"a".repeat(64),transferId:"download",choiceId:"pack",part:1};
  selectionCheckpoint(history,"policy").save(selected,"approved");
  const saved = history.checkpoint!;
  const resume = (change:Partial<typeof selected>, approval = "approved") =>
    selectionCheckpoint(new CandidateHistory([],{...saved,...change}),"policy").cursor(approval);
  expect(resume({})).toEqual({kind:"resume",position:0,choice:{...saved,...selected}});
  for (const change of [{rankingId:"b".repeat(64)}, {transferId:"other"}, {part:0}, {choiceId:"other"}])
    expect(() => resume(change)).toThrow("Mismatched selection checkpoint");
  expect(() => resume({},"changed")).toThrow("Mismatched selection checkpoint");
});

const settings = defaultSettings({ agents: { apiKey: "test-only-key" } });
const forbidden = /private-evidence|test-only-key|https?:\/\/|magnet:/;
const offer = { key: "private-evidence-id", provider: "Fixture", url: "https://private.invalid/?passkey=private-evidence", attributes: { secret: "private-evidence" },
  seeders: 3, infoHash: null, sizeBytes: 12345, title: "A.Fixture.Film.2024.1080p.WEB-DL.H264" };
const movie = { ...fixtureMovie, runtimeMinutes: 100, overview: "private-evidence overview", posterUrl: offer.url };
const episode: TvEpisode = { id: 20, key: "tvdb:220", title: "The premiere", airDate: "2024-01-01", runtimeMinutes: 24,
  refs: [], identity: { stability: "provider", source: "fixture" },
  numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: null, source: "fixture" }] };
const entry: TvEntry = { id: 3, key: "tvdb:200", title: "A Fixture Series", aliases: [], year: 2024, posterUrl: null,
  anime: false, tvdbId: 200, tmdbId: null, episodes: [episode], refs: [], relations: [] };
const tvOffer = { ...offer, title: "A.Fixture.Series.2024.S01E01.1080p.WEB-DL.H264" };
const importClaims = { identityVerified: true, cut: null, source: "web", proper: false };
const file = (title: string, duration: number) => ({ index: 7, name: `${title}.mkv`, sizeBytes: 12345, probe: {
  format: { duration: String(duration), arbitrary: "private-evidence" },
  streams: [{ codec_type: "video", codec_name: "h264", width: 1920, height: 1080 },
    { codec_type: "audio", tags: { language: "eng", arbitrary: "private-evidence" } }],
} });
const selection = { offerKey: offer.key, facts: fixtureFacts(1920), reason: "private-evidence" };
const movieSearch = { movie, offers: [offer], policy, current: null };
const movieImport = { movie, offer, files: [file(offer.title, 6000)], selection, policy };
const tvSearch = { entry, episodes: [episode], policy, offers: [tvOffer] };
const tvImport = { entry, episodes: [episode], policy, offer: tvOffer, files: [file(tvOffer.title, 1440)] };

function decisions(answers: string[] = []) {
  const questions: string[] = [];
  const choicesSeen: { id: string; title: string; preferred?: boolean }[][] = [];
  const fetcher: DecisionsTransport = async (url, init) => {
    expect(url).toBe("https://api.openai.com/v1/decisions");
    expect(new Headers(init.headers).get("authorization")).toBe("Bearer test-only-key");
    expect(String(init.body)).not.toMatch(forbidden);
    const body = JSON.parse(String(init.body));
    const [{ name, choices }] = body.questions;
    const candidates = body.input[0].content[0].data.candidates;
    expect(choices.map((choice: { value: string }) => choice.value)).toEqual([...candidates.map(({ id }: { id: string }) => id), "abstain"]);
    expect(candidates[0].id).toBe("c1");
    choicesSeen.push(candidates);
    questions.push(name);
    const choice = answers.shift() ?? "c1";
    return Response.json({ model: "gpt-6-luna", answers: [{ type: "choice", name, choice, confidence: 0.99,
      probabilities: choices.map(({ value }: { value: string }) => ({ value, probability: value === choice ? 0.99 : 0.01 / (choices.length - 1) })) }],
      usage: { input_tokens: 200, output_tokens: 0, input_tokens_details: { cached_tokens: 0, cache_write_tokens: 0 } } });
  };
  return { fetcher, questions, choicesSeen };
}

function responses(toolName: string, args: unknown, answer: unknown) {
  const requests: ModelRequest[] = [];
  const provider: ModelProvider = { getModel: () => ({
    async getResponse(request) {
      requests.push(request);
      expect(JSON.stringify(request.input)).not.toMatch(forbidden);
      if (requests.length === 1) {
        expect(request.tools.some(tool => tool.name === toolName)).toBe(true);
        return { usage: new Usage(), output: [{ type: "function_call", name: toolName, callId: "fixture-tool",
          arguments: JSON.stringify(args), status: "completed" }] };
      }
      expect(requests.length).toBe(2);
      expect(JSON.stringify(request.input)).toContain("function_call_result");
      return { usage: new Usage(), output: [{ type: "message", role: "assistant", status: "completed",
        content: [{ type: "output_text", text: JSON.stringify(answer) }] }] };
    },
    async *getStreamedResponse() { throw new Error("Unexpected streaming model"); },
  }) };
  return { provider, requests };
}

const noResponses: ModelProvider = { getModel() { throw new Error("Unexpected Responses fallback"); } };
const noMetainfo = async () => { throw new Error("Unexpected torrent inspection"); };

test("all six acquisition questions accept a screened local candidate without running Responses", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db), book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
  const mock = decisions();
  const audioOffer = { ...offer, title: "Dune Frank Herbert Audiobook M4B", mediaType: "audio" as const, guid: "private-evidence", leechers: 0, raw: {} };
  await withAgentUsageAccounting(forStateTransaction(repo), async () => {
    const searched = await selectSearchCandidates(settings, { media: "audio", book, query: "Dune Frank Herbert", results: [audioOffer] }, {
      repo: forBookSearch(repo), modelProvider: noResponses, preferSearchAgent: true, freshAcquisitionDecisions: { fetch: mock.fetcher, minConfidence: 0.95, minMargin: 0.5 },
    });
    expect(searched.selections[0]?.parts).toEqual([audioOffer]);
    const bookFile = { sourcePath: "/private-evidence/Dune Frank Herbert.m4b", relativePath: "Dune Frank Herbert.m4b", ext: ".m4b",
      size: 123, mtimeMs: 0, supportedAudio: true, supportedEbook: false };
    const imported = await selectManualImportPaths(settings, { mediaType: "audio", book, files: [bookFile], releaseTitle: audioOffer.title }, {
      modelProvider: noResponses, freshImportDecisions: mock.fetcher,
    });
    expect(imported.selectedPaths).toEqual([bookFile.sourcePath]);
    const movies = createMovieDecider(settings, noResponses, noMetainfo, mock.fetcher);
    expect(await movies.select(movieSearch)).toMatchObject({ offerKey: offer.key, facts: { source: "web", height: 1080 }, matchingOffers: [] });
    expect(await movies.inspect(movieImport)).toMatchObject({ fileIndex: 7, facts: { identityVerified: true, source: "web", cut: null } });
    const tv = createTvDecider(settings, noResponses, undefined, noMetainfo, mock.fetcher);
    expect((await tv.select(tvSearch)).offer).toBe(tvOffer);
    expect((await tv.inspect(tvImport)).files[0]).toMatchObject({ fileIndex: 7, episodeIds: [episode.id], facts: { identityVerified: true } });
  });
  expect(mock.questions).toEqual(["book_release", "book_import", "movie_release", "movie_import", "tv_release", "tv_import"]);
  const metrics = agentUsagePrometheus(forStateRead(repo));
  for (const question of mock.questions) expect(metrics).toContain(`podible_agent_acquisition_decisions_total{question="${question}",outcome="accepted"} 1`);
  expect(metrics).toMatch(/podible_agent_model_call_seconds_total\{workflow="tv",api="decisions"/);
  expect(metrics).not.toContain("private-evidence");
});

test("abstention escalates to real local tool execution in each new review path", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const mock = decisions(["abstain", "abstain", "abstain", "abstain", "abstain"]);
  const book = { id: 4, title: "Dune", author: "Frank Herbert" };
  const bookFiles = [{ sourcePath: "/private-evidence/Dune Frank Herbert.epub", relativePath: "Dune Frank Herbert.epub", ext: ".epub",
    size: 123, mtimeMs: 0, supportedAudio: false, supportedEbook: true }];
  const bookAgent = responses("listImportFiles", { offset: 0, limit: 1 }, { selectedIndices: [], confidence: 0.8, reason: "Do not import" });
  await withAgentUsageAccounting(forStateTransaction(repo), async () => {
    expect((await selectManualImportPaths(settings, { mediaType: "ebook", book, files: bookFiles },
      { modelProvider: bookAgent.provider, freshImportDecisions: mock.fetcher })).selectedPaths).toEqual([]);
    const movieSelector = responses("listReleases", { offset: 0, limit: 1 }, { index: null, facts: fixtureFacts(), reason: "No eligible release" });
    const movieVerifier = responses("getFileProbe", { fileIndex: 7, offset: 0, limit: 2 }, { fileIndex: null, facts: importClaims, reason: "No eligible feature" });
    expect((await createMovieDecider(settings, movieSelector.provider, noMetainfo, mock.fetcher).select(movieSearch)).offerKey).toBeNull();
    expect((await createMovieDecider(settings, movieVerifier.provider, noMetainfo, mock.fetcher).inspect(movieImport)).fileIndex).toBeNull();
    const tvSelector = responses("getRequestedEpisodes", { offset: 0, limit: 1 }, { index: null, reason: "No eligible release" });
    const tvVerifier = responses("getFileProbe", { fileIndex: 7, offset: 0, limit: 2 }, { files: [], reason: "No safe episode mapping" });
    expect((await createTvDecider(settings, tvSelector.provider, undefined, noMetainfo, mock.fetcher).select(tvSearch)).offer).toBeNull();
    expect((await createTvDecider(settings, tvVerifier.provider, undefined, noMetainfo, mock.fetcher).inspect(tvImport)).files).toEqual([]);
  });
  expect(mock.questions).toEqual(["book_import", "movie_release", "movie_import", "tv_release", "tv_import"]);
  for (const question of mock.questions) expect(agentUsagePrometheus(forStateRead(repo))).toContain(`podible_agent_acquisition_decisions_total{question="${question}",outcome="escalated"} 1`);
});

test("hard gates keep ambiguous or incompatible inputs out of the Decisions fast path", async () => {
  const mock = decisions();
  for (const input of [
    { ...movieSearch, current: fixtureFacts() }, { ...movieSearch, allowDecisions: false },
    { ...movieSearch, offers: [offer, { ...offer, key: "another" }] }, { ...movieSearch, offers: [{ ...offer, seeders: 0 }] },
    { ...movieSearch, policy: { ...policy, cut: "theatrical" } }, { ...movieSearch, offers: [{ ...offer, title: `${offer.title}.Sample` }] },
  ]) {
    const agent = responses("listReleases", { offset: 0, limit: 1 }, { index: null, facts: fixtureFacts(), reason: "Rejected" });
    expect((await createMovieDecider(settings, agent.provider, noMetainfo, mock.fetcher).select(input)).offerKey).toBeNull();
  }
  for (const input of [
    { ...movieImport, files: [file(offer.title, 360)] }, { ...movieImport, files: [file(offer.title, 6000), { ...file(offer.title, 6000), index: 8 }] },
    { ...movieImport, policy: { ...policy, audioLanguages: ["ja"] } },
    { ...movieImport, files: [file(offer.title.replace("H264", "HEVC"), 6000)] },
  ]) {
    const agent = responses("listFiles", { offset: 0, limit: 2 }, { fileIndex: null, facts: importClaims, reason: "Rejected" });
    expect((await createMovieDecider(settings, agent.provider, noMetainfo, mock.fetcher).inspect(input)).fileIndex).toBeNull();
  }
  for (const input of [
    { ...tvSearch, maximumReleaseBytes: 1 }, { ...tvSearch, excludedOfferKeys: [tvOffer.key] },
    { ...tvSearch, entry: { ...entry, anime: true } },
    { ...tvSearch, offers: [{ ...tvOffer, title: tvOffer.title.replace("S01E01", "S01E02") }] },
    { ...tvSearch, episodes: [episode, { ...episode, id: 21 }] },
  ]) {
    const agent = responses("getRequestedEpisodes", { offset: 0, limit: 2 }, { index: null, reason: "Rejected" });
    expect((await createTvDecider(settings, agent.provider, undefined, noMetainfo, mock.fetcher).select(input)).offer).toBeNull();
  }
  expect(mock.questions).toEqual([]);
});

test("multiple screened video releases use Decisions without letting it override tier or preferences", async () => {
  const movieLow = { ...offer, key: "movie-low", title: offer.title.replace("1080p", "720p") };
  const tvLow = { ...tvOffer, key: "tv-low", title: tvOffer.title.replace("1080p", "720p") };
  const movieInput = { ...movieSearch, offers: [movieLow, offer] };
  const tvInput = { ...tvSearch, offers: [tvOffer, tvLow] };
  const mock = decisions(["c2", "c1", "c1"]);
  expect((await createMovieDecider(settings, noResponses, noMetainfo, mock.fetcher).select(movieInput)).offerKey).toBe(offer.key);
  expect((await createTvDecider(settings, noResponses, undefined, noMetainfo, mock.fetcher).select(tvInput)).offer).toBe(tvOffer);
  expect(mock.choicesSeen.map(set => set.map(candidate => candidate.preferred))).toEqual([[false, true], [true, false]]);
  const escalation = responses("listReleases", { offset: 0, limit: 2 }, { index: 1, facts: fixtureFacts(1920), reason: "Higher policy tier" });
  expect((await createMovieDecider(settings, escalation.provider, noMetainfo, mock.fetcher).select(movieInput)).offerKey).toBe(offer.key);
  expect(escalation.requests).toHaveLength(2);
  expect(mock.questions).toEqual(["movie_release", "tv_release", "movie_release"]);
});

test("the bounded video cohort accepts twelve screened choices, but not thirteen", async () => {
  const offers = Array.from({ length: 11 }, (_, index) => ({ ...offer, key: `normal-${index}`, sizeBytes: 12345 + index }));
  const proper = { ...offer, key: "proper", title: `${offer.title}.PROPER` };
  const mock = decisions(["c12"]);
  const decider = createMovieDecider(settings, noResponses, noMetainfo, mock.fetcher);
  expect((await decider.select({ ...movieSearch, offers: [...offers, proper] })).offerKey).toBe(proper.key);
  expect(mock.choicesSeen[0]).toHaveLength(12);
  expect(mock.choicesSeen[0]?.filter(candidate => candidate.preferred)).toHaveLength(1);
  const agent = responses("listReleases", { offset: 0, limit: 2 }, { index: 11, facts: fixtureFacts(1920), reason: "Proper release" });
  expect((await createMovieDecider(settings, agent.provider, noMetainfo, mock.fetcher).select({ ...movieSearch,
    offers: [...offers, proper, { ...offer, key: "thirteenth" }] })).offerKey).toBe(proper.key);
  expect(mock.questions).toEqual(["movie_release"]);
});

test.each([false, true])("managed review cannot publish by fallback or select an unowned file (invalid index: %s)", async invalid => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db), book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "managed-review-")));
  const client = new MockBookTorrentClient(path.join(root, ".podible", "downloads"));
  const config = { ...settings, libraryRoot: root };
  const mock = decisions(["abstain"]);
  let reviews = 0;
  const request = async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
    const url = input instanceof Request ? input.url : String(input);
    if (url.endsWith("/decisions")) return mock.fetcher(url, init!);
    if (!url.endsWith("/responses")) throw new Error("Unexpected request");
    reviews++;
    expect(String(init?.body)).not.toContain("unowned.pdf");
    const text = JSON.stringify({ selectedIndices: invalid ? [1] : [], confidence: 1, reason: "Fixture decision" });
    return Response.json({ id: "resp_fixture", status: "completed", output: [
      { type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text, annotations: [] }] },
    ] });
  };
  const transport = spyOn(globalThis, "fetch").mockImplementation(Object.assign(request, { preconnect: fetch.preconnect }));
  try {
    const torrent = bencode.encode({ info: { name: "Dune Frank Herbert.pdf", length: 10, "piece length": 16384, pieces: Buffer.alloc(20) } });
    const binding = await registerBookDownload(forRegisterBookDownload(repo), config, book.id, torrent, { bookTorrentClient: client },binding=>binding,"audio");
    const release = repo.bookReleases.create({ bookId: book.id, provider: "fixture", title: "Dune Frank Herbert PDF",
      mediaType: "ebook", url: offer.url, infoHash: binding.info_hash, status: "downloaded" });
    repo.bookTorrents.attach(binding.info_hash, release.id);
    const record = client.records.get(binding.info_hash)!;
    Object.assign(record.snapshot, { complete: true, bytesDone: 10, state: "seeding" });
    const file = record.files[0]!.path;
    await fs.writeFile(file, "%PDF-1.4\n%");
    const other = path.join(path.dirname(file), "unowned.pdf");
    await fs.writeFile(other, "%PDF-1.4\n%");
    const job = repo.jobs.createJob({ type: "import", bookId: book.id, releaseId: release.id,
      payload: { preferAgentFirst: true, basePath: other, selectedPaths: [other] } });
    await expect(processImportJob({ db: repo.db, getSettings: () => config, bookTorrentClient: client, onLog() {} }, job))
      .rejects.toThrow(invalid ? "out-of-range file index" : "did not confirm a safe file");
    expect(reviews).toBe(1);
    expect(repo.assets.findAssetByImportKey(`import:${job.id}`)).toBeNull();
    expect(repo.bookReleases.get(release.id)?.status).toBe("downloaded");
  } finally {
    transport.mockRestore();
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("movie reuse requires proven eligibility and ranks tier before preference, then stable ID", () => {
  const version = (id: number, tier: number, preferenceScore: number) => ({
    id, quality: { eligibility: "eligible" as const, tier, preferenceScore, reasons: [], breakdown: [] },
  });
  const unverified = { id: 1, quality: { ...version(1, 5, 10).quality, eligibility: "needs-verification" as const } };
  expect(bestReusableVersion([unverified])).toBeNull();
  expect(bestReusableVersion([unverified, version(2, 1, 100), version(3, 2, 0), version(5, 2, 3), version(4, 2, 3)])).toBe(4);
});

test("stalled packs probe distinct boundaries and split only still missing requested episodes", () => {
  expect(recoveryProbes([])).toEqual([]);
  expect(recoveryProbes([1, 2])).toEqual([1, 2]);
  expect(recoveryProbes([1, 2, 3, 4, 5])).toEqual([1, 5, 3]);
  const history = new CandidateHistory([{offer:new RejectedRelease("stalled","pack","hash"),action:"next"}]);
  expect(history.splitAfterStall("splittable",[3, 4],new Set([1, 4]))).toBeUndefined();
  expect(history.splitAfterStall("splittable",[2, 3, 4, 5],new Set([1, 2, 4, 5]))?.groups).toEqual([[2, 4], [5]]);
});

test("replaying a rejected choice keeps its original decision and leaves the next search intact", () => {
  const release = new RejectedRelease("stalled","manual","ABC");
  const history = new CandidateHistory([{offer:release,action:"stop"}]);
  expect(history.record(release,"next",() => { throw Error("Overwrote the saved choice"); })).toBe("stop");
  expect(history.entries).toEqual([release]);
});

test("prior exclusions do not manufacture failures and only one independent split is allowed", () => {
  const history = new CandidateHistory([]);
  history.exclude(["prior"],["ABC"]);
  const items = ["first","second"];
  const missing = new Set(items);
  expect(history.excludes("alias","abc")).toBe(true);
  expect(history.downloadFailed("prior")).toBe(false);
  expect(history.splitAfterStall("splittable",items,missing)).toBeUndefined();
  const stall = new RejectedRelease("stalled","current","DEF");
  history.record(stall,"next");
  history.record(stall,"next");
  expect(history.excludedTransfers).toEqual(["abc","def"]);
  expect(history.downloadFailed("current")).toBe(true);
  expect(history.downloadFailed("prior")).toBe(false);
  for (const scope of ["fixed","already-split"] as const)
    expect(history.splitAfterStall(scope,items,missing)).toBeUndefined();
  expect(history.splitAfterStall("splittable",items,missing)).toEqual({
    stalled:[{key:"current",hash:"def"}],groups:[["first"],["second"]],
  });
  history.record(new RejectedRelease("capacity","alternate","GHI"),"next");
  expect(history.splitAfterStall("splittable",items,missing)).toBeUndefined();
});
