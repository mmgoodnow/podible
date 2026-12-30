// Keep the standalone smoke test on the same registered HTTP and worker
// path as the mixed application checks.
import { withLibrary } from "./application-integration-host";

await withLibrary(async app => {
  const { items } = await app.request();
  await app.finish(items);
  console.log("Verified", app.active().join(", "));
});
