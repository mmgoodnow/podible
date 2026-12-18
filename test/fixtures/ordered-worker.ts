import { dirname } from "node:path";
import { workerData } from "node:worker_threads";
import { bootBackgroundWorker } from "../../src/runtime/worker-bootstrap";
import { orderedAlbum } from "./ordered-album";

await bootBackgroundWorker({startupMaintenance:false,itemServices:orderedAlbum(dirname(workerData.databasePath))});
