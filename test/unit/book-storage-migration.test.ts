import type { BookRow, ReleaseRow } from "../../src/app-types";
import { offlineDatabase, convertAndStart } from "../fixtures/offline-lifecycle";
import { expect, test } from "bun:test";
import { runMigrations } from "../../src/db/offline-migrations";
import { BooksRepo } from "../../src/repo";

test("mutable provider GUID migration preserves legacy releases and keeps infohash identity unique", () => {
  using db = offlineDatabase();
  const book = db.query<BookRow,[]>(
    "INSERT INTO books(title,author,added_at,updated_at) VALUES('A library work','Synthetic Author','2026-01-01','2026-01-01') RETURNING *"
  ).get()!;
  const input = {
    bookId: book.id,
    provider: "Fixture",
    providerGuid: "reused-guid",
    title: "Original edition",
    mediaType: "audio" as const,
    infoHash: "a".repeat(40),
    url: "https://fixture.invalid/original",
  };
  const add = (hash:string) => db.query<ReleaseRow,[number,string,string,string,string,string,string]>(
    `INSERT INTO releases(book_id,provider,provider_guid,title,media_type,info_hash,url,snatched_at,status,updated_at)
      VALUES(?,?,?,?,?,?,?,'2026-01-01','snatched','2026-01-01') RETURNING *`
  ).get(input.bookId,input.provider,input.providerGuid,input.title,input.mediaType,hash,input.url)!;
  const original = add(input.infoHash);
  db.exec("DELETE FROM schema_migrations WHERE id=44");
  db.exec(
    "CREATE UNIQUE INDEX ux_releases_provider_guid ON releases(provider,provider_guid) WHERE provider_guid IS NOT NULL",
  );
  expect(() =>
    add("b".repeat(40)),
  ).toThrow();
  runMigrations(db);
  convertAndStart(db);
  const repo = new BooksRepo(db);
  expect(repo.bookReleases.get(original.id)).toEqual(original);
  expect(repo.bookTorrents.get(original.info_hash)).toBeNull();
  const replacement = repo.bookReleases.create({
    ...input,
    infoHash: "b".repeat(40),
    title: "Corrected edition",
    url: "https://fixture.invalid/corrected",
  });
  expect(repo.bookReleases.byProviderGuid("Fixture", "reused-guid")?.id).toBe(
    replacement.id,
  );
  expect(repo.bookReleases.byInfoHash(original.info_hash)?.id).toBe(original.id);
  expect(() =>
    repo.bookReleases.create({ ...input, providerGuid: "different-guid" }),
  ).toThrow();
  expect(repo.bookReleases.forBook(book.id)).toHaveLength(2);
  expect(repo.catalog.getBookRow(book.id)).toEqual(book);
});
