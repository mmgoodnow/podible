import { forBookSearch, forStateRead, forStateTransaction } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { Usage, type ModelProvider, type ModelRequest } from "@openai/agents-core";
import { agentUsagePrometheus, withAgentUsageAccounting } from "../../src/agent-usage";
import { initializeApplication } from "../../src/db";
import { selectManualImportPaths, selectSearchCandidates } from "../../src/library/agents";
import type { DecisionsTransport } from "../../src/media/decisions";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";

const settings = defaultSettings({ agents: { apiKey: "test-only-key" } });
const forbidden = /private-evidence|test-only-key|https?:\/\/|magnet:/;
const offer = { key: "private-evidence-id", provider: "Fixture", url: "https://private.invalid/?passkey=private-evidence", attributes: { secret: "private-evidence" },
  seeders: 3, infoHash: null, sizeBytes: 12345, title: "A.Fixture.Film.2024.1080p.WEB-DL.H264" };
function decisions(answers: string[] = []) {
  const questions: string[] = [];
  const fetcher: DecisionsTransport = async (url, init) => {
    expect(url).toBe("https://api.openai.com/v1/decisions");
    expect(new Headers(init.headers).get("authorization")).toBe("Bearer test-only-key");
    expect(String(init.body)).not.toMatch(forbidden);
    const body = JSON.parse(String(init.body));
    const [{ name, choices }] = body.questions;
    const candidates = body.input[0].content[0].data.candidates;
    expect(choices.map((choice: { value: string }) => choice.value)).toEqual([...candidates.map(({ id }: { id: string }) => id), "abstain"]);
    expect(candidates[0].id).toBe("c1");
    questions.push(name);
    const choice = answers.shift() ?? "c1";
    return Response.json({ model: "gpt-6-luna", answers: [{ type: "choice", name, choice, confidence: 0.99,
      probabilities: choices.map(({ value }: { value: string }) => ({ value, probability: value === choice ? 0.99 : 0.01 / (choices.length - 1) })) }],
      usage: { input_tokens: 200, output_tokens: 0, input_tokens_details: { cached_tokens: 0, cache_write_tokens: 0 } } });
  };
  return { fetcher, questions };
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

test("book selection and manual import accept a screened local candidate without running Responses", async () => {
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
  });
  expect(mock.questions).toEqual(["book_release", "book_import"]);
  const metrics = agentUsagePrometheus(forStateRead(repo));
  for (const question of mock.questions) expect(metrics).toContain(`podible_agent_acquisition_decisions_total{question="${question}",outcome="accepted"} 1`);
  expect(metrics).toMatch(/podible_agent_model_call_seconds_total\{workflow="book-selection",api="decisions"/);
  expect(metrics).not.toContain("private-evidence");
});

test("abstention escalates to real local tool execution in book import", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const mock = decisions(["abstain"]);
  const book = { id: 4, title: "Dune", author: "Frank Herbert" };
  const bookFiles = [{ sourcePath: "/private-evidence/Dune Frank Herbert.epub", relativePath: "Dune Frank Herbert.epub", ext: ".epub",
    size: 123, mtimeMs: 0, supportedAudio: false, supportedEbook: true }];
  const bookAgent = responses("listImportFiles", { offset: 0, limit: 1 }, { selectedIndices: [], confidence: 0.8, reason: "Do not import" });
  await withAgentUsageAccounting(forStateTransaction(repo), async () => {
    expect((await selectManualImportPaths(settings, { mediaType: "ebook", book, files: bookFiles },
      { modelProvider: bookAgent.provider, freshImportDecisions: mock.fetcher })).selectedPaths).toEqual([]);
  });
  expect(mock.questions).toEqual(["book_import"]);
  for (const question of mock.questions) expect(agentUsagePrometheus(forStateRead(repo))).toContain(`podible_agent_acquisition_decisions_total{question="${question}",outcome="escalated"} 1`);
});
