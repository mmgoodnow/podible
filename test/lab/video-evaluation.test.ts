import { evaluateMovie } from "./movie-evaluation";
import { evaluateTvImport } from "./tv-import-model";
import { modelEvidencePage as evidencePage } from "../../src/media/model-evidence";
import { expect, test } from "bun:test";
import { Usage, type ModelProvider, type ModelRequest } from "@openai/agents-core";
import { validateTvImportPlan } from "./tv-import-plan";
import { defaultSettings } from "@podible/application/settings";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import type { TvEntry, TvEpisode } from "../../src/tv/types";
import { compactTvImportEvidence, compactTvImportLegend, inlineTvImportEvidence } from "./tv-import-evidence";

const episode: TvEpisode = { id: 12, key: "tvdb:1001", title: "First of a sequel", airDate: "2020-01-01", runtimeMinutes: 24,
  refs: [], identity: { stability: "provider", source: "fixture" },
  numbering: [{ scheme: "tvdb-aired", season: 2, episode: 1, absolute: null, source: "fixture" },
    { scheme: "anidb", season: 1, episode: 1, absolute: null, source: "fixture" }] };
const entry: TvEntry = { id: 3, key: "anidb:200", title: "A Sequel", aliases: ["An Aggregate Series"], year: 2020,
  posterUrl: null, anime: true, tvdbId: 100, tmdbId: null, episodes: [episode], refs: [], relations: [
    { key: "anidb:199", title: "A Prequel", relation: "PREQUEL", source: "fixture" }] };
const offer = { key: "release", title: "An Aggregate Series 02x01", provider: "Fixture", sizeBytes: 1234,
  seeders: 3, infoHash: null, url: "https://private.invalid/torrent?passkey=hidden", attributes: { secret: "hidden" } };
const files = [{ index: 0, name: "A Sequel - 01.mkv", sizeBytes: 1234,
  probe: { format: { duration: "1440" }, streams: [{ codec_type: "video", codec_name: "h264", width: 1920, height: 1080 }, { codec_type: "audio", tags: { language: "jpn" } }] } }];
const claims = { identityVerified: true, cut: null, source: "web" as const, proper: null };
const plan = { files: [{ fileIndex: 0, episodeIds: [episode.id], facts: claims, reason: "Anime-local 1 maps to provider season 2 episode 1." }], reason: "One whole requested episode." };
function provider(outputs: unknown[]) {
  const calls: ModelRequest[] = [];
  const model: ModelProvider = { getModel() { return {
    async getResponse(request) {
      calls.push(request);
      const value = outputs[calls.length - 1];
      return { usage: new Usage(), output: Array.isArray(value) ? value : [{ type: "message" as const, role: "assistant" as const,
        status: "completed" as const, content: [{ type: "output_text" as const, text: JSON.stringify(value) }] }] };
    }, async *getStreamedResponse() { throw new Error("unused"); },
  }; } };
  return { model, calls };
}

test("TV verifier uses probe policy evidence and preserves episode IDs across numbering schemes", async () => {
  const fake = provider([[{ type: "function_call", name: "assessCandidate", callId: "assess", arguments: JSON.stringify({ fileIndex: 0, facts: claims }), status: "completed" }], plan]);
  const result = await evaluateTvImport({ entry, episodes: [episode], policy: defaultVideoQualityPolicy, offer, files }, defaultSettings(), fake.model);
  expect(result.files[0]?.episodeIds).toEqual([12]);
  expect(JSON.stringify(fake.calls[1]?.input)).toContain("eligible");
  expect(JSON.stringify(fake.calls)).not.toContain("hidden");
});

test("a small TV pack has all requested episodes and sanitized stream evidence in the first model call", async () => {
  const episodes = Array.from({ length: 12 }, (_, i) => ({ ...episode, id: 200 + i, title: `Requested member ${i + 1}` }));
  const candidates = episodes.map((_, i) => ({ ...files[0]!, index: i, name: `Downloaded member ${i + 1}.mkv`,
    probe: { ...files[0]!.probe, format: { duration: "1440", secret: "private-probe-tag" } },
  }));
  const expected = { ...plan, files: episodes.map(({ id }, i) => ({ ...plan.files[0]!, fileIndex: i, episodeIds: [id] })) };
  const fake = provider([expected]);
  expect(await evaluateTvImport({ entry, episodes, policy: defaultVideoQualityPolicy,
    offer, files: candidates }, defaultSettings(), fake.model)).toEqual(expected);
  expect(fake.calls).toHaveLength(1);
  const first = JSON.stringify(fake.calls[0]!.input);
  expect(first).toContain("inlineEvidence");
  expect(first).toContain("streamProfiles");
  expect(first).toContain("Requested member 12");
  expect(first).toContain("Downloaded member 12.mkv");
  expect(first).toContain("1440");
  expect(first).toContain("jpn");
  expect(first).not.toContain("private-probe-tag");
  expect(first).not.toContain("passkey");
  expect(fake.calls[0]!.tools.map(tool => tool.name)).toContain("getFileProbes");
});

test("compact TV evidence round trips exactly, preserving stream order, paging and distinct profiles", () => {
  const streams = [
    ...files[0]!.probe.streams,
    { codec_type: "video", codec_name: "mjpeg", disposition: { attached_pic: 1 } },
    ...Array.from({ length: 10 }, () => ({ codec_type: "subtitle", tags: { language: "eng" } })),
  ];
  const probe = { format: { duration: "1440.001" }, streams };
  const same = { format: { duration: "1452.002" }, streams };
  const different = { format: {}, streams: [streams[1]!, streams[0]!, ...streams.slice(2)] };
  const episodes = [episode, { ...episode, id: 13, runtimeMinutes: null, identity: { ...episode.identity, stability: "ephemeral" as const },
    numbering: Array.from({ length: 31 }, (_, i) => ({ scheme: "anidb", source: "mapping", season: null, episode: null, absolute: i + 1 })) }];
  const evidence = inlineTvImportEvidence([probe, same, different].map((probe, i) => ({ ...files[0]!, index: 4 + i, probe })), episodes)!;
  const packed = compactTvImportEvidence(evidence);
  expect(packed.streamProfiles).toHaveLength(2);
  expect(packed.files.map(file => file[6])).toEqual([0, 0, 1]);
  expect(packed.numberingSources).toHaveLength(3);
  const absent = <T>(v: T | null) => v ?? undefined;
  const decoded = {
    files: packed.files.map(([index, name, sizeBytes, duration, streamCount, nextOffset, profile]) => ({
      index, name, sizeBytes, format: { duration: absent(duration) }, streamCount, nextOffset,
      streams: packed.streamProfiles[profile]!.map(([type, codec, width, height, transfer, picture, language]) => ({
        codec_type: absent(type), codec_name: absent(codec), width: absent(width), height: absent(height),
        color_transfer: absent(transfer), disposition: { attached_pic: absent(picture) }, tags: { language: absent(language) },
      })),
    })),
    episodes: packed.episodes.map(([id, key, title, runtimeMinutes, numbering, stability, moreNumbering]) => ({
      id, key, title, runtimeMinutes, numbering: numbering.map(([coordinate, season, episode, absolute]) => {
        const [scheme, source] = packed.numberingSources[coordinate]!;
        return { scheme, season, episode, absolute, source };
      }), identity: { stability }, moreNumbering,
    })),
  };
  expect(decoded).toStrictEqual(evidence);
  expect(JSON.stringify(packed).length + compactTvImportLegend.length).toBeLessThan(JSON.stringify(evidence).length);
});

test("inline compaction does not change the overview and paging for large TV packs", async () => {
  const fake = provider([plan]);
  const candidates = Array.from({ length: 17 }, (_, index) => ({ ...files[0]!, index }));
  await evaluateTvImport({ entry, episodes: [episode], policy: defaultVideoQualityPolicy, offer, files: candidates }, defaultSettings(), fake.model);
  expect(JSON.stringify(fake.calls[0]?.input)).not.toContain("inlineEvidence");
  expect(fake.calls[0]!.tools.map(tool => tool.name)).toContain("listFiles");
});

test("TV import validation rejects invented files, ordinal IDs, and duplicate episode assignments", () => {
  const validate = (raw: unknown) => validateTvImportPlan(raw, files, [episode], entry);
  expect(validate(plan)).toEqual(plan);
  expect(() => validate({ ...plan, files: [{ ...plan.files[0], fileIndex: 1 }] })).toThrow("unknown");
  expect(() => validate({ ...plan, files: [{ ...plan.files[0], episodeIds: [1] }] })).toThrow("unknown");
  expect(() => validate({ ...plan, files: [{ ...plan.files[0], episodeIds: [12, 12] }] })).toThrow("duplicate");
  expect(validate({ files: [], reason: "No complete requested episode." }).files).toEqual([]);
});

test("TV import excludes another season's files without rejecting valid partial packs or alternative numbering", () => {
  const aired = (season: number, number: number) => ({ scheme: "tvdb:aired", season, episode: number, absolute: null, source: "fixture" });
  const earlier = { ...episode, id: 8, airDate: "2019-10-31", numbering: [aired(2, 1)] };
  const first = { ...episode, airDate: "2026-10-20", numbering: [aired(3, 1)] };
  const second = { ...first, id: 13, numbering: [aired(3, 2)] };
  const show = { ...entry, year: 2016, anime: false, episodes: [earlier, first, second] };
  const different = { ...files[0]!, name: "Show.S02/Show.S02E01 (2019).mkv" };
  const current = { ...files[0]!, index: 1, name: "Show.S03E02 (2026).mkv" };
  const mapping = { ...plan.files[0]!, fileIndex: 1, episodeIds: [second.id] };
  const result = validateTvImportPlan({ ...plan, files: [...plan.files, mapping] }, [different, current], [first, second], show);
  expect(result.files).toEqual([mapping]);
  expect(result.reason).toContain("different season");
  expect(validateTvImportPlan(plan, [different], [first], show).files).toEqual([]);
  const alternate = { ...first, numbering: [...first.numbering, { ...aired(2, 1), scheme: "alternate" }] };
  expect(validateTvImportPlan(plan, [different], [alternate], show)).toEqual(plan);
  for (const name of ["Show.S02E01.mkv", "Show.S02E01 (2016).mkv", "Show.S02E05 (2019).mkv", "Show (2019)/Show.S03E01.mkv"])
    expect(validateTvImportPlan(plan, [{ ...different, name }], [first], show)).toEqual(plan);
});

test("import verifier retrieves file/probe evidence without receiving a whole manifest or arbitrary probe tags upfront",async()=>{
  const candidates=Array.from({length:50},(_,i)=>({...files[0]!,index:i,name:`Playable file ${i}.mkv`,
    probe:{...files[0]!.probe,format:{duration:"1440",irrelevant:"x".repeat(100_000)}}}));
  const fake=provider([
    [{type:"function_call",name:"listFiles",callId:"files",arguments:'{"offset":10,"limit":10}',status:"completed"}],
    [{type:"function_call",name:"getFileProbe",callId:"probe",arguments:'{"fileIndex":15,"offset":0,"limit":10}',status:"completed"}],
    [{type:"function_call",name:"assessCandidate",callId:"quality",arguments:JSON.stringify({fileIndex:15,facts:claims}),status:"completed"}],
    {...plan,files:[{...plan.files[0]!,fileIndex:15}]},
  ]);
  await evaluateTvImport({entry,episodes:[episode],policy:defaultVideoQualityPolicy,offer,files:candidates}, defaultSettings(), fake.model);
  expect(JSON.stringify(fake.calls[0]!.input)).not.toContain("Playable file 15");
  expect(JSON.stringify(fake.calls[1]!.input)).toContain("Playable file 15");
  const history=fake.calls[2]!.input;
  if(!Array.isArray(history)) throw new Error("Expected probe tool history");
  const probe=history.find(item=>item.type==="function_call_result"&&item.name==="getFileProbe");
  if(probe?.type!=="function_call_result"||Array.isArray(probe.output)||typeof probe.output==="string"||probe.output.type!=="text") throw new Error("Missing probe evidence");
  expect(JSON.parse(probe.output.text).format.duration).toBe("1440");
  expect(JSON.stringify(fake.calls)).not.toContain("irrelevant");
});

test("evidence pages honor a character budget without silently dropping records",()=>{
  const values=Array.from({length:10},(_,i)=>({i,text:"x".repeat(4000)}));
  const first=evidencePage(values,0,10,value=>value);
  expect(first.items).toHaveLength(2);expect(first.total).toBe(10);expect(first.nextOffset).toBe(2);
  expect(evidencePage(values,first.nextOffset!,10,value=>value).items[0]).toEqual(values[2]);
});

test("a TV reading can be partial but cannot invent episodes or assign a file twice", () => {
  const probe = { streams: [
    { codec_type: "video", codec_name: "h264", width: 1280, height: 720 },
    { codec_type: "audio", tags: { language: "eng" } },
  ] };
  const facts = { identityVerified: true, source: "web" as const, cut: null, proper: false };
  const files = [3, 8].map(index => ({ index, name: index + ".mkv", sizeBytes: 100, probe }));
  const plan = { reason: "verified", files: files.map(({ index }) => ({
    fileIndex: index, episodeIds: [index], facts, reason: "matched",
  })) };

  const episodes = files.map(({ index }) => ({ id: index, airDate: null, numbering: [] }));
  const validate = (rows: typeof plan.files) => validateTvImportPlan({ ...plan, files: rows }, files, episodes, { year: null, episodes });
  expect(validate(plan.files)).toEqual(plan);
  expect(validate(plan.files.slice(1)).files).toEqual(plan.files.slice(1));
  const first = plan.files[0]!;
  expect(validate([{ ...first, episodeIds: [3, 8] }]).files[0]!.episodeIds).toEqual([3, 8]);
  expect(() => validate([{ ...first, episodeIds: [3, 11] }])).toThrow("episode");
  expect(() => validate([first, first])).toThrow("duplicate file");
});

test("movie comparison sends only public evidence and rejects an invented choice", async () => {
  const choices = [
    { title:"Film 720p WEB", url:"https://private.invalid/file?passkey=private-value" },
    { title:"Film 1080p WEB", probe: {
      format: { duration:"1440", private:"private-value" },
      streams: [{ codec_type:"video", codec_name:"h264", width:1920, height:1080 }],
    } },
  ];
  const movie = { title:"Film", year:2024 };
  const fake = provider([{ index:1, reason:"Matches the higher tier." }]);
  expect((await evaluateMovie(defaultSettings(),movie,choices,fake.model)).index).toBe(1);
  expect(fake.calls).toHaveLength(1);
  const prompt = JSON.stringify(fake.calls[0]!.input);
  expect(prompt).toContain("1920");
  expect(prompt).not.toContain("private-value");
  const invalid = provider([{ index:choices.length, reason:"Not a candidate" }]);
  await expect(evaluateMovie(defaultSettings(),movie,choices,invalid.model)).rejects.toThrow();
});
