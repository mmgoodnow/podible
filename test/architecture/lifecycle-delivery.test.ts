import { test } from "bun:test";
import { deliveryJobs } from "./application-worker-discovery";
import { workerSweep } from "./application-worker-probe";

test("Book, movie and TV feed jobs expose only a lease-bound delivery and keep credentials outside decisions", async () => {
  await deliveryJobs(workerSweep(true));
});
