import { Database } from "bun:sqlite";
import { spyOn } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { parentPort } from "node:worker_threads";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { currentEffects, effectPhase } from "../../src/runtime/execution-effects";
import { createOperationRuntime } from "../../src/worker/operation-runtime";

const port = parentPort!;
using db = new Database(":memory:");
initializeApplication(db);
const repo = new BooksRepo(db);
repo.ensureSettings();
repo.catalog.createBook({ title: "Stall", author: "Fixture" });
repo.createJob({ type: "metadata_hydration", payload: { secret: "private-payload" } });
using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
  effectPhase("private-phase");
  currentEffects()!.signal.addEventListener("abort", () => port.postMessage("aborted"), { once: true });
  await new Promise<void>(resolve => port.once("message", () => resolve()));
  return {};
});
const runtime = createOperationRuntime({ repo, getSettings: () => repo.getSettings(), onLog() {} },
  undefined, undefined, { stallMs: 30 });
await runtime.reconcile();
await runtime.stop();
port.close();
