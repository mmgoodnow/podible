import { bridge, historicalFixture } from "../fixtures/application";
import { openDatabase } from "../../src/db";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { SelectionStore } from "@podible/lifecycle/selections";

test("selection migration preserves copy references and shared source order without retaining duplicate records", () => {
  const file = historicalFixture();
  const scope = { media: "tv", targetId: 9 };
  const selected = { key: "pack", provider: "primary", infoHash: null };
  const digest = createHash("sha256").update(selected.key).digest("hex");
  const copy = (acquisitionId: number, key: string) => ({
    id: randomUUID(), scope, acquisitionId, selectedOfferKey: selected.key,
    offer: { ...selected, key, provider: "other", attributes: { tracker: key } },
  });
  const a = copy(1, "a"), b = copy(2, "b"), c = copy(1, "c");
  const review = { reason: "shared pack" };
  {
    using original = new Database(file);
    const save = (key: string, value: unknown) =>
      original.run("INSERT INTO app_state VALUES (?,?,'now')", [key, JSON.stringify(value)]);
    save("unrelated:book:selection", { untouched: true });
    save("release-selection:tv:1:" + digest, { selected, review, copies: [a, c] });
    save("release-selection:tv:2:" + digest, { selected, copies: [b] });
    save("release-selection:source:tv:9:" + digest, [a.id, b.id, c.id]);
    for (const item of [a, c]) save("cross-seed:selected-copy:" + item.id, item);
  }
  expect(() => bridge(file)).toThrow("Inconsistent selected copy evidence");
  {
    using intact = new Database(file);
    expect(intact.query("SELECT count(*) FROM app_state").values()).toEqual([[6]]);
    intact.run("INSERT INTO app_state VALUES (?,?,'now')", ["cross-seed:selected-copy:"+b.id,JSON.stringify(b)]);
  }
  bridge(file);
  // The archived migration ends at 56. Current workers require a prepared installation.
  expect(() => openDatabase(file)).toThrow("Unsupported lifecycle installation");
  using db = new Database(file);
  db.exec("PRAGMA foreign_keys = ON");
  const store = new SelectionStore(db);
  expect(store.get("tv", 1, "pack")).toEqual({ selected, review, copies: [a, c] });
  expect(store.copy(b.id)).toEqual(b);
  expect(store.forSource(scope, 3, "pack")).toEqual([a, b, c]);
  expect(store.forSource(scope, 2, "pack")).toEqual([b, a, c]);
  expect(store.forSource({ ...scope, targetId: 10 }, 3, "pack")).toEqual([]);
  expect(db.query("SELECT key FROM app_state").values()).toEqual([["unrelated:book:selection"]]);
  expect(() => store.remember(scope, 1, selected, [copy(1, "d").offer, { ...a.offer, provider: "changed" }]))
    .toThrow("Copy identity changed");
  expect(store.forSource(scope, 3, "pack")).toEqual([a, b, c]);
});
