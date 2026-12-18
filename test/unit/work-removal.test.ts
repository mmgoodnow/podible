import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { LifecycleStore } from "@podible/lifecycle/store";
import { initializeApplication } from "../../src/db";

for (const conflict of ["request", "acquisition"]) {
  test(`removal rolls back when the supplied ${conflict} belongs to another work`, () => {
    using db = new Database(":memory:");
    initializeApplication(db);
    const store = new LifecycleStore(db);
    for (const workId of ["a","b"]) {
      store.request({ id:"request:"+workId, userId:1, family:"example", workId,
        items:[{id:workId,format:"sample",policyKey:"standard"}] });
      store.begin({ id:"attempt:"+workId, reason:"initial", itemIds:[workId] });
    }
    const scope = { attempts:["attempt:a"], requests:["request:a"], privateReleases:[] };
    expect(() => store.forgetWork("a",conflict === "request"
      ? {...scope,requests:[...scope.requests,"request:b"]}
      : {...scope,attempts:[...scope.attempts,"attempt:b"]})).toThrow("shared with another work");
    expect(store.status("attempt:a")).toBe("open");
    expect(store.item("a").claims).toBe(1);
    store.forgetWork("a",scope);
    expect(() => store.item("a")).toThrow("Unknown item");
    expect(store.item("b").claims).toBe(1);
    expect(store.status("attempt:b")).toBe("open");
  });
}
