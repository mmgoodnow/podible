import { drive, type Program } from "@podible/engine/acquisition";
import { planMovie } from "../../src/movies/acquisition";
import { planTv } from "../../src/tv/acquisition";
import { planBook } from "../../src/worker/acquire";
import { planDownload } from "../../src/worker/downloads";

// Direct adapter tests omit the worker lease, not the production engine.
function direct<Args extends unknown[]>(plan: (...args:Args) => Program) {
  return (...args:Args) => drive(plan(...args));
}
export const acquireMovie = direct(planMovie);
export const acquireTv = direct(planTv);
export const processAcquireJob = direct(planBook);
export const processDownloadJob = direct(planDownload);
