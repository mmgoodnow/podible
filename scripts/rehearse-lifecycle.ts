import { Database } from "bun:sqlite";
import { constants, copyFileSync, existsSync, lstatSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { convertLifecycle, verifyConversion } from "../src/db/lifecycle/convert";

function stamp(path: string) {
  const stat = lstatSync(path, { bigint: true });
  if (!stat.isFile() || !stat.size || ["-wal", "-shm", "-journal"].some(ext => existsSync(path + ext)))
    throw new Error("Use a closed, self-contained SQLite backup");
  return [stat.dev, stat.ino, stat.size, stat.ctimeNs, stat.mtimeNs].join(":");
}

export function rehearseLifecycle(source: string) {
  const before = stamp(source);
  const directory = mkdtempSync(join(tmpdir(), "podible-lifecycle-"));
  try {
    const copy = join(directory, "rehearsal.sqlite");
    copyFileSync(source, copy, constants.COPYFILE_EXCL);
    if (stamp(source) !== before) throw new Error("Source changed during copy");
    {
      using db = new Database(copy, { readwrite: true });
      convertLifecycle(db);
    }
    using reopened = new Database(copy, { readonly: true });
    const report = verifyConversion(reopened);
    if (stamp(source) !== before) throw new Error("Source changed during rehearsal");
    return report;
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  if (Bun.argv.length !== 3) throw new Error("Expected one closed backup path");
  console.log(JSON.stringify(rehearseLifecycle(Bun.argv[2]!), null, 2));
}
