import { BooksRepo } from "../src/repo";
import { advanceBackfill } from "../src/worker/backfill-operation";
import { IndexerError, indexerFailure } from "../src/media/indexer-errors";
import { rehearseHandoff } from "./rehearse-handoff";

// Simulate a provider cooldown at the saved wake time. Never load connection
// settings or attempt a network call, even if run outside the isolated lab.
let unavailable = 0, unexpected = 0;
const forbidden = (): never => { unexpected++; throw new Error("External service disabled"); };
try {
  const report = await rehearseHandoff(Bun.argv[2]!, Bun.argv[3]!, async (db, work, now) => {
    const repo = new BooksRepo(db);
    if (!repo.usesOperationJobs()) throw new Error("Missing activation marker");
    await advanceBackfill({ repo, getSettings: forbidden, movieFeedMatcher: forbidden,
      tvFeedMatcher: forbidden, bookFeedMatcher: forbidden }, work, {
      async sources() {
        unavailable++;
        throw new IndexerError(indexerFailure("Offline rehearsal", 429, now + 60_000));
      },
      gateway: { search: forbidden },
    }, () => now);
  });
  if (unexpected || !unavailable) throw new Error("Unverified provider behavior");
  console.log(JSON.stringify({ ...report, unavailable, unexpected }));
} catch {
  console.error("Could not verify detached backfill");
  process.exitCode = 1;
}
