import { setSystemTime, spyOn } from "bun:test";
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { workerData } from "node:worker_threads";
import { bootBackgroundWorker } from "../../src/runtime/worker-bootstrap";
import { external } from "../architecture/lifecycle-client";
import { albumRegistration } from "./album-family/lifecycle";

const root = dirname(workerData.databasePath);
if (existsSync(join(root,"next-search"))) setSystemTime(Date.now() + 31 * 60_000);
spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
external(root,"finish");
await bootBackgroundWorker({startupMaintenance:false,lifecycleReaders:[albumRegistration]});
