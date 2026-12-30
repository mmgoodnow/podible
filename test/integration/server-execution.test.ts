import { operationRow } from "../fixtures/operation-row";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { CURRENT_OPENLIBRARY_METADATA_VERSION } from "../../src/library/hydration";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { importRouter } from "../../src/rpc/import-router";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";

test("server starts durable media execution, serves its published asset, and drains on SIGTERM", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-server-execution-"));
  const db = new Database(path.join(root, "podible.sqlite"));
  db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
  initializeApplication(db);
  const repo = testStores(db);
  const settings = defaultSettings({ libraryRoot: path.join(root, "library") });
  settings.retention.minimumFreeBytes = 1024 ** 2;
  repo.settings.updateSettings(settings);
  const book = repo.catalog.createBook({ title: "Acceptance PDF", author: "Fixture" });
  repo.catalog.updateBookMetadata(book.id, { openLibraryMetadataVersion: CURRENT_OPENLIBRARY_METADATA_VERSION });
  await mkdir(path.join(root, "library"),{recursive:true});
  const source = path.join(root, "library", "fixture.pdf");
  const bytes = "%PDF-1.4\nfixture\n%%EOF\n";
  await writeFile(source, bytes);
  const {jobId} = await rpcContext(repo,rpcToken(repo,"admin"))
    .execute(importRouter.routes.manual,{bookId:book.id, mediaType:"ebook",path:source},"import.manual");
  const user = repo.identity.upsertUser({ provider: "plex", providerUserId: "fixture", username: "fixture", isAdmin: true });
  repo.identity.createSession(user.id, hashSessionToken("fixture-token"), new Date(Date.now() + 60_000).toISOString());
  const child = Bun.spawn([process.execPath, "run", "server.ts"], {
    cwd: path.resolve(import.meta.dir, "../.."),
    env: { ...process.env, CONFIG_DIR: root, PORT: "0", NODE_ENV: "test" },
    stdout: "pipe",
    stderr: "pipe"
  });
  let output = "";
  const readOutput = (async () => {
    const reader = child.stdout.getReader();
    for (;;) {
      const { value, done } = await reader.read();
      if (done) return;
      output += new TextDecoder().decode(value);
    }
  })();
  try {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline && (repo.jobs.getJob(jobId)?.status !== "succeeded" || !output.includes("listening")))
      await Bun.sleep(30);
    expect(repo.jobs.getJob(jobId)?.status).toBe("succeeded");
    const base = /listening on (http:\/\/localhost:\d+)/.exec(output)?.[1];
    expect(base).toBeDefined();
    const asset = repo.assets.listAssetsByBook(book.id)[0]!;
    const response = await fetch(`${base}/ebook/${asset.id}`, { headers: { cookie: "podible_session=fixture-token" } });
    expect(response.status).toBe(200);
    expect(await response.text()).toBe(bytes);
    expect(await readFile(repo.assets.getAssetFiles(asset.id)[0]!.path, "utf8")).toBe(bytes);
    child.kill("SIGTERM");
    const exit = await Promise.race([child.exited, Bun.sleep(5_000).then(() => -1)]);
    expect(exit).toBe(0);
    const link = operationRow(repo.db, jobId)!;
    expect(repo.operations.get(link.id)?.status).toBe("done");
    expect(await Bun.file(path.join(root, "execution.sqlite")).exists()).toBe(false);
  } finally {
    child.kill("SIGKILL");
    await child.exited;
    await readOutput;
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);
