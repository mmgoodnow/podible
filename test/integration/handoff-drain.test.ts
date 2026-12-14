import { drainBlocker } from "../../src/runtime/drain-blocker";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { join } from "node:path";
import { copyFileSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { handoffFence, drainedExit } from "../../src/runtime/handoff";
import { stageHandoff } from "../../scripts/rehearse-handoff";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "drain-"));
  return { root, fence: handoffFence(root), [Symbol.dispose]() { rmSync(root, { recursive: true, force: true }); } };
}

test("only a clean drain exit confirms closure, and a restart retains the hold", () => {
  using f = fixture();
  f.fence.begin();
  expect(() => f.fence.begin()).toThrow();
  for (const code of [0, 1, 137]) {
    f.fence.exited(code);
    expect(f.fence.status()).toBe("unconfirmed");
  }
  f.fence.exited(drainedExit);
  expect(handoffFence(f.root).status()).toBe("closed");
  f.fence.resume();
  expect(f.fence.status()).toBe("open");
  f.fence.begin();
  expect(f.fence.status()).toBe("unconfirmed");
  f.fence.resume();
});

function server(root: string) {
  return Bun.spawn([process.execPath, "run", "server.ts"], {
    cwd: join(import.meta.dir, "../.."),
    env: { ...process.env, NODE_ENV: "test", PORT: "0", CONFIG_DIR: root },
    stdout: "pipe", stderr: "pipe",
  });
}

async function run(root: string, check: (base: string) => Promise<void>) {
  const child = server(root);
  try {
    let output = "";
    for await (const bytes of child.stdout) {
      output += new TextDecoder().decode(bytes);
      const base = /listening on (http:\/\/localhost:\d+)/.exec(output)?.[1];
      if (!base) continue;
      await check(base);
      expect(await Promise.race([child.exited, Bun.sleep(12_000).then(() => -1)])).toBe(drainedExit);
      return;
    }
    throw new Error("Application exited before listening");
  } finally {
    child.kill("SIGKILL");
    await child.exited;
  }
}

test("hold intake, finish sleeping work, stage a closed pair and start only the new worker", async () => {
  using f = fixture();
  const app = join(f.root, "podible.sqlite");
  const journal = join(f.root, "execution.sqlite");
  const destination = join(f.root, "staged");
  let jobId: number;
  {
    using db = openDatabase(app);
    const repo = new BooksRepo(db);
    repo.ensureSettings();
    jobId = repo.createJob({ type: "metadata_hydration", nextRunAt: new Date(Date.now() + 5500).toISOString() }).id;
  }
  await run(f.root, async base => {
    f.fence.begin();
    await Bun.sleep(1600);
    const response = await fetch(base + "/rpc");
    expect(response.status).toBe(503);
    expect(await response.text()).toBe("Library maintenance");
    expect(f.fence.status()).toBe("unconfirmed");
  });
  f.fence.exited(drainedExit);
  const refused = server(f.root);
  expect(await refused.exited).not.toBe(0);
  // Simulate standalone backups only after confirming a complete checkpoint.
  for (const path of [app, journal]) {
    using db = new Database(path, { readwrite: true });
    expect(db.query("PRAGMA wal_checkpoint(TRUNCATE)").get()).toMatchObject({ busy: 0, log: 0, checkpointed: 0 });
    copyFileSync(path, path + ".backup");
  }
  const report = await stageHandoff(app + ".backup", journal + ".backup", destination);
  expect(report.verified).toBeGreaterThan(0);
  const staged = join(destination, "podible.sqlite");
  const native = handoffFence(destination);
  let next: number;
  {
    using db = openDatabase(staged);
    const repo = new BooksRepo(db);
    expect(repo.getJobStatus(jobId)).toBe("succeeded");
    next = repo.createJob({ type: "metadata_hydration", nextRunAt: new Date(Date.now() + 2500).toISOString() }).id;
    expect(drainBlocker(db, null)).toBe("operations");
  }
  await run(destination, async () => { native.begin(); });
  using db = openDatabase(staged);
  expect(new BooksRepo(db).getJobStatus(next)).toBe("succeeded");
  expect(drainBlocker(db, null)).toBeNull();
  expect(await Bun.file(join(destination, "execution.sqlite")).exists()).toBe(false);
  expect(f.fence.status()).toBe("closed");
}, 35_000);
