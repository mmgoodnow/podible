import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { signalFeed, watchFeed } from "../../src/runtime/persistence/engine-feed-signal";

test("only an assigned, committed delivery can interrupt a running search", async () => {
  using db = new Database(":memory:");
  db.run("CREATE TABLE deliveries (acquisition TEXT PRIMARY KEY)");
  const ready = () => !!db.query("SELECT 1 FROM deliveries WHERE acquisition='movie:7'").get();
  const waiter = watchFeed(db,"movie:7",ready);
  let received = false;
  void waiter.arrival.then(() => {received = true;});
  const assign = db.transaction((rollback:boolean) => {
    db.run("INSERT INTO deliveries VALUES ('movie:7')");
    signalFeed(db,"movie:7");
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
  const previous = watchFeed(first,"movie:9",() => {wakes.push("old");return true;});
  signalFeed(first,"movie:9");
  const next = watchFeed(first,"movie:9",() => {wakes.push("new");return true;});
  const other = watchFeed(second,"movie:9",() => {wakes.push("other");return true;});
  previous.close();
  signalFeed(first,"movie:10");
  await Bun.sleep(0);
  expect(wakes).toEqual([]);
  signalFeed(first,"movie:9");
  await next.arrival;
  expect(wakes).toEqual(["new"]);
  next.close();
  other.close();
});
