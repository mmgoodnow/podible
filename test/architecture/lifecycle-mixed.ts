// Run separately to expose the first unsupported route. A failure here
// must remain a failure until the mixed workload actually completes.
import { mkdir } from "node:fs/promises";
import { withLibrary } from "./application-integration-host";
import { external, prepare } from "./lifecycle-client";

await withLibrary(async app => {
  const { root, settings } = app.f;
  await prepare(root);
  for (const dir of [settings.libraryRoot, settings.tv.managedRoot])
    await mkdir(dir, { recursive: true });
  external(root, "finish");
  const { ordered } = await app.request();
  console.log("Queued audiobook, ebook, movie, TV and fictional album. Album acquisition", ordered.acquisitionId);
  await app.drain();
});
