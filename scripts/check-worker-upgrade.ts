import { $ } from "bun";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

// Last dual worker, running its native operations path. Its dependencies and
// workspace packages must never resolve through the current checkout.
const revision = "dfd14bdbd7e486788e44cfa388a1b2f9767aa8fe";
const previous = await mkdtemp(path.join(os.tmpdir(), "podible-previous-"));
try {
  await $`git archive ${revision} src packages test/fixtures patches package.json bun.lock tsconfig.json | tar -x -C ${previous}`;
  await $`bun install --frozen-lockfile --ignore-scripts`.cwd(previous);
  await $`PODIBLE_PREVIOUS_WORKER=${previous} bun test test/integration/movie-upgrade-acceptance.test.ts -t "SQLite RPC upgrade"`;
  await $`PODIBLE_ROLLBACK_WORKER=${previous} bun test test/integration/movie-upgrade-acceptance.test.ts -t "SQLite RPC upgrade"`;
} finally {
  await rm(previous, { recursive: true, force: true });
}
