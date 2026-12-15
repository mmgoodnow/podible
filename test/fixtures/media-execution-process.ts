import { appendFileSync, existsSync, promises as fs } from "node:fs";
import { Database } from "bun:sqlite";
import { Usage, type ModelProvider } from "@openai/agents-core";
import { BooksRepo } from "../../src/repo";
import type { SyncTransactionCallback } from "../../src/db-transaction";
import { testWorker } from "./native-worker";
import { connectBookTorrentFixture } from "../mocks/book-torrent";

const [root, boundary = ""] = process.argv.slice(2);
if (!root) throw new Error("Missing fixture root");
const db = new Database(`${root}/domain.sqlite`);
db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
const repo = new BooksRepo(db);
async function checkpoint(name: string) {
  appendFileSync(`${root}/events`, `${name}\n`);
  // Stop synchronously at the file read. A signal from the parent can
  // otherwise freeze a later timer tick holding SQLite's writer lock.
  if (name === "before-publication" && name === boundary && !existsSync(`${root}/resume`)) {
    if (db.inTransaction) throw new Error("Cannot suspend inside a write transaction");
    process.kill(process.pid,"SIGSTOP");
  }
  while (name === boundary && !existsSync(`${root}/resume`)) await Bun.sleep(20);
}
const readdir = fs.readdir.bind(fs);
fs.readdir = (async (...args: Parameters<typeof fs.readdir>) => {
  const result = await readdir(...args);
  const directory = String(args[0]);
  if (directory.includes(`${root}/library/`) && !directory.includes("/.podible/"))
    await checkpoint("before-publication");
  return result;
}) as typeof fs.readdir;
const transaction = BooksRepo.prototype.transaction;
let approvalPending = false;
let selectionPending = false;
const transactionDepth = new WeakMap<BooksRepo, number>();
BooksRepo.prototype.transaction = function <T>(fn: SyncTransactionCallback<T>): T {
  const depth = (transactionDepth.get(this) ?? 0) + 1;
  transactionDepth.set(this, depth);
  let value: T;
  try {
    value = transaction.call(this, fn) as T;
  } finally {
    transactionDepth.set(this, depth - 1);
  }
  if (depth === 1 && value && typeof value === "object" && "status" in value && value.status === "downloaded")
    observe("download:inspect");
  if (selectionPending && !db.inTransaction) {
    selectionPending = false;
    observe("audio:selection");
  }
  if (approvalPending && !db.inTransaction) {
    approvalPending = false;
    observe("before-snatch");
  }
  if (depth === 1 && value && typeof value === "object" && "mime" in value && "source_release_id" in value) {
    appendFileSync(`${root}/events`, "asset-publication\n");
    if (boundary === "asset-publication" && !existsSync(`${root}/resume`)) process.kill(process.pid, "SIGSTOP");
  }
  return value;
};
const bookTorrentClient = connectBookTorrentFixture(await fs.readFile(`${root}/book-torrent-url`, "utf8"));
const ensureAdded = bookTorrentClient.ensureAdded.bind(bookTorrentClient);
bookTorrentClient.ensureAdded = async (input) => {
  const ref = await ensureAdded(input);
  await checkpoint("external-snatch");
  return ref;
};
const modelProvider: ModelProvider = {
  getModel: () => ({
    getResponse: async (request) => {
      if (JSON.stringify(request).includes("primaryQuery")) {
        const input = typeof request.input === "string" ? request.input : request.input
          .flatMap(item => item.type === "message" && item.role === "user"
            ? typeof item.content === "string" ? [item.content] : item.content.flatMap(part => part.type === "input_text" ? [part.text] : [])
            : []).join("");
        return { usage: new Usage(), output: [{ type: "message", role: "assistant", status: "completed",
          content: [{ type: "output_text", text: JSON.stringify({ primaryQuery: JSON.parse(input).query, alternateQuery: null }) }] }] };
      }
      const importing = JSON.stringify(request).includes("selectedIndices");
      await checkpoint(importing ? "import-agent" : "search-agent");
      let selectedIndices: number[] = [];
      if (importing) {
        let prompt = "";
        if (typeof request.input === "string") prompt = request.input;
        else for (const item of request.input) {
          if (item.type !== "message" || item.role !== "user") continue;
          prompt += typeof item.content === "string" ? item.content : item.content
            .flatMap((content) => content.type === "input_text" ? [content.text] : []).join("\n");
        }
        const filesJson = /^Files \[index, path, size\]:\n(.+)$/m.exec(prompt)?.[1];
        if (!filesJson) throw new Error("Missing fixture importable-file list");
        const files = JSON.parse(filesJson) as [index: number, path: string, size: number | string][];
        selectedIndices = files.map(([index]) => index);
        if (!selectedIndices.length) throw new Error("Fixture has no importable files");
      }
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
                  selections: [{ manifestation: { label: "Two parts", editionNote: null }, parts: [0, 1] }],
                  selectedIndices,
                  confidence: 0.99,
                  reason: "Fixture selection"
                })
              }
            ]
          }
        ]
      };
    },
    getStreamedResponse: async function* () {
      throw new Error("Streaming not used");
    }
  })
};
// Observe real commits rather than a second worker's step names.
const seen = new Set<string>();
function observe(name:string) {
  if (seen.has(name)) return;
  seen.add(name);
  appendFileSync(`${root}/events`, name + "\n");
  if (name === boundary && !existsSync(`${root}/resume`)) process.kill(process.pid, "SIGSTOP");
}
const { OperationStore } = await import("../../src/db/operations");
const persist = OperationStore.prototype.checkpoint;
OperationStore.prototype.checkpoint = function(claim, state, stage) {
  persist.call(this,claim,state,stage);
  if (claim.kind === "acquire" && state && typeof state === "object" && "audio" in state &&
      state.audio && typeof state.audio === "object" && "rankingId" in state.audio) {
    if ("approved" in state.audio) approvalPending = true;
    else if (!("handedOff" in state.audio)) selectionPending = true;
  }
};
const runtime = await testWorker({
    repo,
    getSettings: () => repo.getSettings(),
    modelProvider,
    bookTorrentClient,
    onLog: (message) => appendFileSync(`${root}/worker.log`, `${message}\n`)
  }, {
    leaseMs: 300,
  });
const deadline = Date.now() + 12_000;
while (Date.now() < deadline) {
  await runtime.reconcile();
  const jobs = repo.listRecentJobs(100);
  if (jobs.length === 1 && jobs[0]!.status === "cancelled") {
    await runtime.stop();
    db.close();
    process.exit(0);
  }
  if (
    jobs.length >= 3 &&
    jobs.every((job) => job.status === "succeeded" || job.status === "cancelled")
  ) {
    await runtime.stop();
    db.close();
    process.exit(0);
  }
  await Bun.sleep(30);
}
console.error(JSON.stringify(repo.listRecentJobs(100)));
await runtime.stop();
db.close();
process.exit(1);
