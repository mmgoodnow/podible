import { Database } from "bun:sqlite";
import { spyOn } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { parentPort } from "node:worker_threads";
import { initializeApplication } from "../../src/db";
import { testStores } from "./stores";
import { currentEffects, effectPhase } from "../../src/runtime/execution-effects";
import { createOperationRuntime } from "../../src/worker/operation-runtime";

const port = parentPort!;
using db = new Database(":memory:");
initializeApplication(db);
const repo = testStores(db);
repo.settings.ensureSettings();
repo.catalog.createBook({ title: "Stall", author: "Fixture" });
repo.jobs.createJob({ type: "metadata_hydration", payload: { secret: "private-payload" } });
using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
  effectPhase("private-phase");
  currentEffects()!.signal.addEventListener("abort", () => port.postMessage("aborted"), { once: true });
  await new Promise<void>(resolve => port.once("message", () => resolve()));
  return {};
});
const runtime = createOperationRuntime({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {} },
  undefined, undefined, { stallMs: 30 });
await runtime.reconcile();
await runtime.stop();
port.close();
