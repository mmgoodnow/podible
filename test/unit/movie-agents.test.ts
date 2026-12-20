import { expect, test } from "bun:test";
import type { ModelProvider, ModelRequest } from "@openai/agents-core";
import { Usage } from "@openai/agents-core";
import { createMovieDecider } from "../../src/movies/agents";
import { defaultSettings } from "@podible/application/settings";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { fixtureFacts, fixtureMovie } from "../fixtures/movie-services";
import { TEXT_AGENT_MODEL } from "../../src/ai-models";
import type { ReleaseOffer } from "../../src/media/offers";

test("movie agent uses the shared model, bounded structured selection and no provider URLs in prompts", async () => {
  const requests: ModelRequest[] = [];
  let modelName: string | undefined;
  const provider: ModelProvider = {
    getModel(name) {
      modelName = name;
      return {
        getResponse: async (request) => {
          requests.push(request);
          return {
            usage: new Usage(),
            output: [
              {
                type: "message",
                role: "assistant",
                status: "completed",
                content: [
                  {
                    type: "output_text",
                    text: JSON.stringify({
                      index: 0,
                      facts: fixtureFacts(),
                      reason: "Matches target film and theatrical cut",
                    }),
                  },
                ],
              },
            ],
          };
        },
        getStreamedResponse: async function* () {
          throw new Error("unused");
        },
      };
    },
  };
  const decider = createMovieDecider(defaultSettings(), provider);
  const result = await decider.select({
    movie: fixtureMovie,
    policy: defaultVideoQualityPolicy,
    current: null,
    offers: [
      {
        key: "opaque",
        title: "Untagged Fixture Film",
        provider: "test",
        sizeBytes: 1000,
        seeders: 3,
        infoHash: null,
        url: "https://secret.invalid/?apikey=hidden",
        attributes: { private: "hidden" },
      },
    ],
  });
  expect(result.offerKey).toBe("opaque");
  expect(result.matchingOffers).toEqual([]);
  expect(modelName).toBe(TEXT_AGENT_MODEL);
  expect(JSON.stringify(requests)).not.toContain("hidden");
});

function selectionProvider(outputs: unknown[]) {
  const requests: ModelRequest[] = [];
  const model: ModelProvider = { getModel: () => ({
    async getResponse(request) {
      requests.push(request);
      const value = outputs[requests.length - 1];
      return { usage: new Usage(), output: Array.isArray(value) ? value : [{ type: "message" as const,
        role: "assistant" as const, status: "completed" as const,
        content: [{ type: "output_text" as const, text: JSON.stringify(value) }] }] };
    }, async *getStreamedResponse() { throw new Error("unused"); },
  }) };
  return { requests, model };
}
const selectionOffer: ReleaseOffer = { key: "base", title: "Film 1080p WEB encode A", provider: "Tracker A", sizeBytes: 1000,
  seeders: 3, url: "https://secret.invalid/?passkey=hidden", infoHash: "a".repeat(40),
  attributes: { attr: [{ name: "downloadvolumefactor", value: "1" }, { name: "private", value: "hidden" }], description: "hidden" } };
function assessment(indexes: number[]) {
  return [{ type: "function_call", name: "assessCrossSeedability", callId: "coverage",
    arguments: JSON.stringify({ indexes }), status: "completed" }];
}

test("movie inspection failures never send credential-bearing errors to the model", async () => {
  const fake = selectionProvider([[{ type: "function_call", name: "inspectRelease", callId: "inspect",
    arguments: '{"index":0}', status: "completed" }],
    { index: null, facts: fixtureFacts(), reason: "Could not inspect candidate." }]);
  const decider = createMovieDecider(defaultSettings(), fake.model, async () => {
    throw new Error("Network failure for https://tracker.invalid/fixture-movie-secret/announce");
  });
  const result = await decider.select({ movie: fixtureMovie, policy: defaultVideoQualityPolicy, current: null, offers: [selectionOffer] });
  expect(result.offerKey).toBeNull();
  expect(fake.requests).toHaveLength(2);
  expect(JSON.stringify(fake.requests[1]?.input)).toContain("Could not inspect this release's torrent file.");
  expect(JSON.stringify(fake.requests)).not.toContain("fixture-movie-secret");
});
function assessmentOutputs(request: ModelRequest) {
  if (!Array.isArray(request.input)) throw new Error("Expected agent tool history");
  return request.input.flatMap(item => item.type === "function_call_result" && item.name === "assessCrossSeedability"
    ? [JSON.parse(typeof item.output === "string" ? item.output : !Array.isArray(item.output) && item.output.type === "text"
      ? item.output.text : "null")] : []);
}

test("movie selector executes distinct-tracker evidence tool and retains all semantic copies, including same-tracker uploads", async () => {
  const offers = [selectionOffer, { ...selectionOffer, key: "second-upload", provider: " TRACKER A ", infoHash: "b".repeat(40) },
    { ...selectionOffer, key: "free-copy", provider: "Tracker B", infoHash: "c".repeat(40), attributes: { attr: { name: "freeleech", value: "true" }, secret: "hidden" } },
    { ...selectionOffer, key: "different-cut", title: "Film extended alternate encode" }];
  const fake = selectionProvider([assessment([0, 1, 2]), {
    index: 2, matchingIndexes: [0, 1, 2], facts: fixtureFacts(), reason: "Equal quality/coverage; two trackers and a viable freeleech source.",
    alternatives: [{index:3, facts:fixtureFacts(1280),reason:"Eligible other encode"}, {index:99,facts:fixtureFacts(),reason:"Unknown"}],
  }]);
  const result = await createMovieDecider(defaultSettings(), fake.model).select({ movie: fixtureMovie,
    policy: defaultVideoQualityPolicy, current: null, offers });
  expect(result.offerKey).toBe("free-copy");
  expect(result.matchingOffers).toEqual([offers[0]!, offers[1]!]);
  expect(result.matchingOffers?.[0]).toBe(offers[0]!);
  expect(result.alternatives).toEqual([{offer:offers[3],review:{facts:fixtureFacts(1280),reason:"Eligible other encode"}}]);
  expect(fake.requests).toHaveLength(2);
  expect(assessmentOutputs(fake.requests[1]!)[0]).toMatchObject({ distinctTrackerCount: 2,
    sizeEvidence: { distinctCount: 1 }, hashEvidence: { distinctCount: 3 } });
  expect(assessmentOutputs(fake.requests[1]!)[0].offers[2].downloadVolumeFactor).toBe(0);
  expect(JSON.stringify(fake.requests)).not.toContain("hidden");
  const instructions = fake.requests[0]!.systemInstructions;
  expect(instructions).toContain("only to break ties among viable releases with equal quality and episode coverage");
  expect(instructions).toContain("Group copies by same work, encode, cut");
  expect(instructions).toContain("Don't search just to boost tracker count");
  expect(instructions).toContain("shared hashes may not add a registration");
});

test("bad grouping tool indexes return feedback and invalid copies do not change the primary decision", async () => {
  const fake = selectionProvider([assessment([0, 0]), { index: 0, matchingIndexes: [], facts: fixtureFacts(), reason: "No proven alternatives." }]);
  await createMovieDecider(defaultSettings(), fake.model).select({ movie: fixtureMovie,
    policy: defaultVideoQualityPolicy, current: null, offers: [selectionOffer] });
  expect(assessmentOutputs(fake.requests[1]!)[0].error).toContain("unique known");
  for (const [index, matchingIndexes] of [[0, [1]], [0, [0, 0]], [null, [0]]] as const) {
    const bad = selectionProvider([{ index, matchingIndexes, facts: fixtureFacts(), reason: "Invalid output." }]);
    const selection = await createMovieDecider(defaultSettings(), bad.model).select({ movie: fixtureMovie,
      policy: defaultVideoQualityPolicy, current: null, offers: [selectionOffer] });
    expect(selection.offerKey).toBe(index === null ? null : selectionOffer.key);
    expect(selection.matchingOffers).toEqual([]);
  }
});

test("import agent checks real policy in its tool loop without escalating irrelevant unknown facts", async () => {
  const requests: ModelRequest[] = [];
  const decision = {
    fileIndex: 0,
    facts: { identityVerified: true, cut: null, source: "web", proper: null },
    reason:
      "Matching playable feature; no edition or language restriction was requested",
  };
  const provider: ModelProvider = {
    getModel: () => ({
      getResponse: async (request) => {
        requests.push(request);
        return {
          usage: new Usage(),
          output:
            requests.length === 1
              ? [
                  {
                    type: "function_call",
                    callId: "assess-1",
                    name: "assessCandidate",
                    arguments: JSON.stringify({
                      fileIndex: 0,
                      facts: decision.facts,
                    }),
                    status: "completed",
                  },
                ]
              : [
                  {
                    type: "message",
                    role: "assistant",
                    status: "completed",
                    content: [
                      { type: "output_text", text: JSON.stringify(decision) },
                    ],
                  },
                ],
        };
      },
      getStreamedResponse: async function* () {
        throw new Error("unused");
      },
    }),
  };
  const result = await createMovieDecider(defaultSettings(), provider).inspect({
    movie: fixtureMovie,
    policy: defaultVideoQualityPolicy,
    offer: {
      key: "test",
      title: "A Fixture Film",
    },
    selection: { offerKey: "test", facts: fixtureFacts(), reason: "Selected" },
    files: [
      {
        index: 0,
        name: "feature.mkv",
        sizeBytes: 1234,
        probe: {
          streams: [
            {
              codec_type: "video",
              codec_name: "h264",
              width: 1920,
              height: 1080,
            },
            { codec_type: "audio", tags: { language: "hin" } },
          ],
        },
      },
    ],
  });
  expect(result.fileIndex).toBe(0);
  expect(requests).toHaveLength(2);
  expect(JSON.stringify(requests[1]?.input)).toContain("eligible");
  expect(JSON.stringify(requests[1]?.input)).toContain("import");
});

test("movie import supplies the sole complete probe up front without requiring a second model turn", async () => {
  const result = { fileIndex: 4, facts: { identityVerified: true, cut: null, source: "web" as const, proper: null }, reason: "Full feature" };
  const fake = selectionProvider([result]);
  const file = { index: 4, name: "A Fixture Film.mkv", sizeBytes: 1234, probe: {
    format: { duration: "5400" }, streams: [{ codec_type: "video" }, { codec_type: "audio" },
      { codec_type: "subtitle" }, { codec_type: "subtitle" }, { codec_type: "audio", tags: { language: "jpn" } }],
  } };
  const inspect = (provider: ModelProvider, files: typeof file[]) => createMovieDecider(defaultSettings(), provider).inspect({
    movie: fixtureMovie, policy: defaultVideoQualityPolicy, offer: selectionOffer,
    selection: { offerKey: selectionOffer.key, facts: fixtureFacts(), reason: "Selected" }, files,
  });
  expect(await inspect(fake.model, [file])).toEqual(result);
  expect(fake.requests).toHaveLength(1);
  expect(fake.requests[0]!.systemInstructions).not.toContain("Call assessCandidate before your final decision");
  expect(JSON.stringify(fake.requests[0]!.input)).toContain("jpn");
  const ambiguous = selectionProvider([result]);
  await inspect(ambiguous.model, [file, { ...file, index: 5 }]);
  expect(ambiguous.requests[0]!.systemInstructions).toContain("Call assessCandidate before your final decision");
});
