import { storedEditionScore } from "../fixtures/book-publication";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { rpcToken } from "../fixtures/rpc";
import { testStores } from "../fixtures/stores";

const origin = "https://podible.invalid";

function delivery() {
  const db = openDatabase(":memory:");
  const repo = testStores(db);
  const { id: bookId } = repo.catalog.createBook({ title: "Two readings", author: "A Writer" });
  const authorization = "Bearer " + rpcToken(repo, "reader");
  const serve = createPodibleFetchHandler(db, Date.now(), null);
  const root = mkdtempSync(join(tmpdir(), "book-delivery-"));
  function add(kind: "audio" | "ebook", contents: string) {
    const { id } = repo.assets.addManifestation({ bookId, kind });
    const path = join(root, id + (kind === "audio" ? ".mp3" : ".pdf"));
    writeFileSync(path, contents);
    const size = Buffer.byteLength(contents);
    const asset = repo.assets.addAsset({
      bookId, manifestationId: id, kind: "single", totalSize: size,
      mime: kind === "audio" ? "audio/mpeg" : "application/pdf",
      files: [{ path, size, start: 0, end: size - 1, durationMs: 1000 }],
    });
    return {
      id, url: origin + (kind === "audio" ? "/stream/m/" + id + ".mp3" : "/ebook/" + asset.id),
      usage: () => repo.itemJobs.store.usage(kind + ":" + bookId, "book:" + id).days,
    };
  }
  function get(url: string, method = "GET", range?: string) {
    return serve(new Request(new URL(url, origin).href, { method, headers: { authorization, ...(range && { range }) } }));
  }
  async function library() {
    const response = await serve(new Request(origin + "/rpc", {
      method: "POST", headers: { authorization, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "library.get", params: { bookId } }),
    }));
    return response.json();
  }
  return {
    db, repo, bookId, add, get, library,
    [Symbol.dispose]() {
      db.close();
      rmSync(root, { recursive: true, force: true });
    },
  };
}

test.each(["missing seal", "wrong family"])("book delivery rejects previously issued URLs: %s", async damage => {
  using f = delivery();
  const audio = f.add("audio", "recording");
  const ebook = f.add("ebook", "%PDF-1.4\nTesting\n%%EOF\n");
  const index = "/assets?bookId=" + f.bookId;
  expect(await f.library()).toHaveProperty("result.book.playback", expect.objectContaining({
    audio: expect.objectContaining({ streamUrl: audio.url }), ebook: expect.objectContaining({ downloadUrl: ebook.url }),
  }));
  expect(await (await f.get("/feed.json")).json()).toMatchObject({ items: [{ attachments: [{ url: audio.url }] }] });
  expect(await (await f.get("/feed.xml")).text()).toContain(audio.url);
  expect(await (await f.get(index)).json()).toHaveProperty("assets.length", 2);
  for (const { url } of [audio, ebook]) expect((await f.get(url, "HEAD")).status).toBe(200);

  if (damage === "missing seal") f.db.run("UPDATE lifecycle_versions SET file_manifest=NULL");
  else f.db.run("UPDATE lifecycle_works SET family='uninstalled'");

  expect((await f.get(audio.url, "GET", "bytes=0-2")).status).toBe(404);
  expect((await f.get(ebook.url)).status).toBe(404);
  expect([audio.usage(), ebook.usage()]).toEqual([0, 0]);
  expect(await f.library()).toHaveProperty("result.book.playback", { audio: null, audioOptions: [], ebook: null });
  expect(await (await f.get("/feed.json")).json()).toHaveProperty("items", []);
  expect(await (await f.get("/feed.xml")).text()).not.toContain("<enclosure");
  expect(await (await f.get(index)).json()).toEqual({ assets: [] });
  expect(f.repo.assets.editions(f.bookId).options).toHaveLength(2);
});

test("retained editions remain directly playable and access is attributed to the requested version", async () => {
  using f = delivery();
  const oldAudio = f.add("audio", "original reading");
  const oldEbook = f.add("ebook", "original text");
  for (const { id } of [oldAudio, oldEbook]) storedEditionScore(f.repo.assets, id, -1);
  const audio = f.add("audio", "new reading");
  const ebook = f.add("ebook", "new text");
  expect(await (await f.get("/feed.json")).json()).toMatchObject({ items: [{ attachments: [{ url: audio.url }] }] });
  const response = await f.get(oldAudio.url, "GET", "bytes=2-5");
  expect(response.status).toBe(206);
  expect(await response.text()).toBe("igin");
  expect(await (await f.get(oldEbook.url)).text()).toBe("original text");
  expect([oldAudio.usage(), oldEbook.usage(), audio.usage(), ebook.usage()]).toEqual([1, 1, 0, 0]);

  f.db.run("UPDATE lifecycle_versions SET file_manifest=NULL WHERE id IN (?,?)", ["book:" + oldAudio.id, "book:" + oldEbook.id]);
  for (const { url } of [oldAudio, oldEbook]) expect((await f.get(url)).status).toBe(404);
  expect(await (await f.get(audio.url)).text()).toBe("new reading");
  expect(await (await f.get(ebook.url)).text()).toBe("new text");
});
