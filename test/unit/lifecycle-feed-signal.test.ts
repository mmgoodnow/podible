import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { signalFeed, watchFeed } from "../../src/runtime/persistence/engine-feed-signal";

test("only an assigned, committed delivery can interrupt a running search", async () => {
  using db = new Database(":memory:");
  db.run("CREATE TABLE deliveries (job INTEGER PRIMARY KEY)");
  const ready = () => !!db.query("SELECT 1 FROM deliveries WHERE job=7").get();
  const waiter = watchFeed(db,7,ready);
  let received = false;
  void waiter.arrival.then(() => {received = true;});
  const assign = db.transaction((rollback:boolean) => {
    db.run("INSERT INTO deliveries VALUES (7)");
    signalFeed(db,7);
    if (rollback) throw Error("lost match lease");
  });
  expect(() => assign(true)).toThrow("lost match lease");
  await Bun.sleep(0);
  expect(ready()).toBe(false);
  expect(received).toBe(false);
  assign(false);
  await waiter.arrival;
  expect(ready()).toBe(true);
  expect(received).toBe(true);
  waiter.close();
});

test("a queued signal cannot be inherited by another lease or another database", async () => {
  using first = new Database(":memory:");
  using second = new Database(":memory:");
  const wakes:string[] = [];
  const previous = watchFeed(first,9,() => {wakes.push("old");return true;});
  signalFeed(first,9);
  const next = watchFeed(first,9,() => {wakes.push("new");return true;});
  const other = watchFeed(second,9,() => {wakes.push("other");return true;});
  previous.close();
  signalFeed(first,10);
  await Bun.sleep(0);
  expect(wakes).toEqual([]);
  signalFeed(first,9);
  await next.arrival;
  expect(wakes).toEqual(["new"]);
  next.close();
  other.close();
});
