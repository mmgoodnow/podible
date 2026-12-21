import { appendFileSync, existsSync, promises as fs } from "node:fs";
import { openDatabase } from "../../src/db";
import { bookOutput } from "../../src/db/lifecycle/book-outputs";
import { Usage, type ModelProvider } from "@openai/agents-core";
import { testStores } from "./stores";
import { testWorker } from "./native-worker";
import { connectBookTorrentFixture } from "../mocks/book-torrent";

const [root, boundary = ""] = process.argv.slice(2);
if (!root) throw new Error("Missing fixture root");
const db = openDatabase(`${root}/domain.sqlite`);
db.exec("PRAGMA busy_timeout=5000");
const repo = testStores(db);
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
const pending: string[] = [];
const acquire = db.query<{ id: number }, []>("SELECT id FROM jobs WHERE type = 'acquire'").get();
if (!acquire) throw new Error("Missing fixture acquisition");
const firstOutput = () => bookOutput(db, acquire.id, 0);
if (firstOutput()) seen.add("asset-publication");
function observe(name:string) {
  if (seen.has(name)) return;
  seen.add(name);
  appendFileSync(`${root}/events`, name + "\n");
  if (name === boundary && !existsSync(`${root}/resume`)) process.kill(process.pid, "SIGSTOP");
}
function observeCommitted() {
  if (db.inTransaction) return;
  for (const name of pending) observe(name);
  pending.length = 0;
  if (!seen.has("asset-publication") && firstOutput()) observe("asset-publication");
}
// The asset and its producer are written inside a savepoint. Stop only once
// the enclosing transaction returns successfully, before any follow-up work.
const transaction = db.transaction.bind(db);
db.transaction = <A extends unknown[], T>(fn: (...args: A) => T) => {
  const tx = transaction(fn);
  const wrap = (run: (...args: A) => T) => (...args: A) => {
    const start = pending.length;
    let result: T;
    try {
      result = run(...args);
    } catch (error) {
      pending.length = start;
      throw error;
    }
    observeCommitted();
    return result;
  };
  return Object.assign(wrap(tx), {
    deferred: wrap(tx.deferred), immediate: wrap(tx.immediate), exclusive: wrap(tx.exclusive),
  });
};
const { OperationStore } = await import("../../src/db/operations");
const persist = OperationStore.prototype.checkpoint;
OperationStore.prototype.checkpoint = function(claim, state, stage) {
  persist.call(this,claim,state,stage);
  if (claim.kind !== "acquire") return;
  // Each completed part checkpoints the selection again before import.
  if (stage === "inspect") pending.push("download:inspect");
  if ((stage === "select" || stage === "register") && state && typeof state === "object" && "selection" in state &&
      state.selection && typeof state.selection === "object" && "rankingId" in state.selection) {
    pending.push("approved" in state.selection ? "before-snatch" : "audio:selection");
  }
  observeCommitted();
};
const runtime = await testWorker({
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    modelProvider,
    bookTorrentClient,
    onLog: (message) => appendFileSync(`${root}/worker.log`, `${message}\n`)
  });
const deadline = Date.now() + 12_000;
while (Date.now() < deadline) {
  await runtime.reconcile();
  const jobs = repo.jobs.listRecentJobs(100);
  const [job] = jobs;
  if (jobs.length === 1 && job?.type === "acquire" && (job.status === "succeeded" || job.status === "cancelled")) {
    await runtime.stop();
    db.close();
    process.exit(0);
  }
  await Bun.sleep(30);
}
console.error(JSON.stringify(repo.jobs.listRecentJobs(100)));
await runtime.stop();
db.close();
process.exit(1);
