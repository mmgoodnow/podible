import { drive, fulfill, type Program } from "@podible/engine/acquisition";
import { movieInputs } from "../../src/movies/acquisition-ports";
import { tvInputs } from "../../src/tv/acquisition-ports";
import { planBook } from "../../src/worker/acquire";
import { planDownload } from "../../src/worker/downloads";

// Direct adapter tests omit the worker lease, not the production engine.
function direct<Args extends unknown[]>(plan: (...args:Args) => Program) {
  return (...args:Args) => drive(plan(...args));
}
export const acquireMovie = (...args: Parameters<typeof movieInputs>) => drive(fulfill(() => movieInputs(...args)));
export const acquireTv = (...args: Parameters<typeof tvInputs>) => drive(fulfill(() => tvInputs(...args)));
export const processAcquireJob = direct(planBook);
export const processDownloadJob = direct(planDownload);
