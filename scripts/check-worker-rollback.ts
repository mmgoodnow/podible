import { $ } from "bun";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import os from "node:os";
import path from "node:path";

// The Cyprus baseline. This exercise takes no live paths or connection details.
const revision = "3bddd46e3060dfab16b2bcf2ef388e088bc7c47e";
const previous = await mkdtemp(path.join(os.tmpdir(), "podible-rollback-"));
try {
  await $`git archive ${revision} src packages test/fixtures package.json tsconfig.json | tar -x -C ${previous}`;
  await symlink(path.resolve("node_modules"), path.join(previous, "node_modules"), "dir");
  await $`PODIBLE_ROLLBACK_WORKER=${previous} bun test test/integration/movie-upgrade-acceptance.test.ts -t "restore the baseline pair"`;
} finally {
  await rm(previous, { recursive: true, force: true });
}
