import { dirname } from "node:path";
import { workerData } from "node:worker_threads";
import { bootBackgroundWorker } from "../../src/runtime/worker-bootstrap";
import { orderedInstallation } from "./ordered-album";

await bootBackgroundWorker({startupMaintenance:false,families:orderedInstallation(dirname(workerData.databasePath))});
