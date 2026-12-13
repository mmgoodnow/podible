import { $ } from "bun";
import { copyFile, mkdtemp, rm, symlink } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

// Fixed baseline, not HEAD~1: a multi-commit rollout must still read pre-rollout jobs.
const revision = "bbd1eaef64e3a1275664ae0ad16ab0123423195e";
const previous = await mkdtemp(path.join(os.tmpdir(), "podible-previous-"));
try {
  await $`git archive ${revision} src test/fixtures package.json tsconfig.json | tar -x -C ${previous}`;
  await symlink(path.resolve("node_modules"), path.join(previous, "node_modules"), "dir");
  // The fault injector is test instrumentation, not part of the old application.
  const injector = "test/fixtures/movie-upgrade-process.ts";
  await copyFile(injector, path.join(previous, injector));
  await $`PODIBLE_PREVIOUS_WORKER=${previous} bun test test/integration/movie-upgrade-acceptance.test.ts -t "authenticated upgrade survives"`;
} finally {
  await rm(previous, { recursive: true, force: true });
}
