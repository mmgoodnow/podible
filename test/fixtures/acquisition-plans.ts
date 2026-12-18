import { drive, fulfill } from "@podible/engine/acquisition";
import { movieInputs } from "../../src/movies/acquisition-ports";
import { tvInputs } from "../../src/tv/acquisition-ports";
import { bookInputs } from "../../src/worker/acquire";
import { downloadInputs } from "../../src/worker/downloads";

// Direct adapter tests omit the worker lease, not the production engine.
export const acquireMovie = (...args: Parameters<typeof movieInputs>) => drive(fulfill(() => movieInputs(...args)));
export const acquireTv = (...args: Parameters<typeof tvInputs>) => drive(fulfill(() => tvInputs(...args)));
export const processAcquireJob = (...args: Parameters<typeof bookInputs>) => drive(fulfill(() => bookInputs(...args)));
export const processDownloadJob = (...args: Parameters<typeof downloadInputs>) => drive(fulfill(() => downloadInputs(...args)));
