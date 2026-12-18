import { expect, test } from "bun:test";
import { retirementFixture } from "../fixtures/torrent-retirement";

test("retirement looks up one book's transfers without materializing the whole registry", async () => {
  const f = await retirementFixture({ testBook: true, converted: true });
  try {
    const requests = f.repo.testRequests;
    const book = requests.pending()[0]!;
    const query = f.db.query.bind(f.db);
    const plans: string[] = [];
    f.db.query = ((sql: string) => {
      if (sql.includes("t.native_id hash") && sql.includes("lifecycle_transfer_custody")) {
        const rows = query<{ detail: string }, [number]>("EXPLAIN QUERY PLAN " + sql).all(book.itemId);
        plans.push(...rows.map(row => row.detail));
      }
      return query(sql);
    }) as typeof f.db.query;
    expect(requests.inventory(book)).toHaveLength(1);
    expect(plans.join("\n")).toContain("lifecycle_custody_by_work");
    expect(plans.join("\n")).not.toMatch(/SCAN |MATERIALIZE /);
  } finally { await f.close(); }
});

test("a test book cannot retire a partial inventory when an owner lacks a transfer", async () => {
  const f = await retirementFixture({ testBook: true, converted: true });
  try {
    const requests = f.repo.testRequests;
    const book = requests.pending()[0]!;
    const inventory = requests.inventory(book)!;
    expect(inventory).toHaveLength(1);
    f.db.exec("PRAGMA foreign_keys=OFF");
    const key = f.db.run("INSERT INTO torrent_keys(location_json,offer_key) VALUES('{}','missing')");
    f.db.run("INSERT INTO lifecycle_transfer_custody(transfer_id,work_id,created_at) VALUES('torrent:'||?,'book:'||?,?)",
      [key.lastInsertRowid, book.itemId, book.createdAt]);
    expect(requests.inventory(book)).toBeNull();
    expect(() => requests.withdraw(f.repo, book, inventory)).toThrow("Test ownership changed");
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
  } finally { await f.close(); }
});
