import { constants, promises as fs, lstatSync, realpathSync, readFileSync, renameSync } from "node:fs";
import path from "node:path";

export async function syncDirectory(directory: string) {
  const handle = await fs.open(directory, constants.O_RDONLY | constants.O_NOFOLLOW);
  try { await handle.sync(); } finally { await handle.close(); }
}

// Recheck inside the synchronous mutation fence, not just during planning.
export function assertStagingOwner(directory: string, contentId: string) {
  if (!lstatSync(directory).isDirectory() || realpathSync(directory) !== directory)
    throw new Error("Retention staging is not canonical");
  const marker = path.join(directory, ".owner.json");
  const stat = lstatSync(marker);
  if (!stat.isFile() || stat.size > 1024 || JSON.parse(readFileSync(marker, "utf8"))?.contentId !== contentId)
    throw new Error("Retention staging ownership changed or is unverified");
}

export async function stagingDirectory(root: string, name: ".podible-retention" | ".podible-tv-retention", contentId: string,
  adapters: {
    afterCheckpoint?: (stage: "staging-created" | "staging-initialized") => unknown;
    removeFence: (effect: () => void) => void;
  }) {
  const directory = path.join(root, name);
  const exists = async () => {
    try { await fs.lstat(directory); }
    catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return false; throw error; }
    assertStagingOwner(directory, contentId);
    return true;
  };
  if (await exists()) return directory;
  // Publish only a fully initialized directory. A crash can leave an unused private
  // initializer, never an unmarked staging directory that blocks every retry.
  const temporary = await fs.mkdtemp(path.join(root, name + "-init-"));
  await adapters.afterCheckpoint?.("staging-created");
  const marker = await fs.open(path.join(temporary, ".owner.json"), "wx", 0o600);
  try { await marker.writeFile(JSON.stringify({ contentId })); await marker.sync(); } finally { await marker.close(); }
  await syncDirectory(temporary);
  await adapters.afterCheckpoint?.("staging-initialized");
  adapters.removeFence(() => {
    assertStagingOwner(temporary, contentId);
    if (lstatSync(directory, { throwIfNoEntry: false })) {
      assertStagingOwner(directory, contentId);
      return;
    }
    renameSync(temporary, directory);
  });
  await syncDirectory(root);
  assertStagingOwner(directory, contentId);
  return directory;
}
