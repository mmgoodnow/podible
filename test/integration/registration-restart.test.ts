import { expect, test } from "bun:test";
import { clientId, fixture } from "../fixtures/pressure";
import { interruptVerifiedPublication, testBookJourney } from "../fixtures/journeys";

test("a manual ebook selection survives a lost add and verified publication without blocking notification", async () => {
  await using f = await fixture();
  using interrupted = interruptVerifiedPublication(f);
  const {nativeId, items} = await testBookJourney(f,clientId);
  await f.reopen();
  expect(f.db.query("SELECT native_id FROM lifecycle_transfers").values()).toEqual([[nativeId]]);
  expect(f.db.query(`SELECT event->>'$.receipt.result.notice.item' FROM lifecycle_engine_events
    WHERE event->>'$.receipt.result.kind'='delivered'`).values().flat()).toEqual(items);
  expect(f.db.query("SELECT status FROM operations WHERE kind='acquisition'").values()).toEqual([["done"]]);
});
