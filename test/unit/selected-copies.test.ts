import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { createHash, randomUUID } from "node:crypto";
import { migrateSelectionStore, selectionsSchema, SelectionStore } from "@podible/lifecycle/selections";

test("selection migration preserves copy references and shared source order without retaining duplicate records", () => {
  const db = new Database(":memory:");
  try {
    db.exec(`PRAGMA foreign_keys=ON;
      CREATE TABLE app_state(key TEXT PRIMARY KEY, value_json TEXT NOT NULL, updated_at TEXT NOT NULL);
      ${selectionsSchema}`);
    const save = (key: string, value: unknown) =>
      db.run("INSERT INTO app_state VALUES (?,?,'now')", [key, JSON.stringify(value)]);
    const scope = { media: "tv", targetId: 9 };
    const selected = { key: "pack", provider: "primary", infoHash: null };
    const digest = createHash("sha256").update(selected.key).digest("hex");
    const copy = (acquisitionId: number, key: string) => ({
      id: randomUUID(), scope, acquisitionId, selectedOfferKey: selected.key,
      offer: { ...selected, key, provider: "other", attributes: { tracker: key } },
    });
    const a = copy(1, "a"), b = copy(2, "b"), c = copy(1, "c");
    const review = { reason: "shared pack" };
    save("release-selection:book:unrelated", { untouched: true });
    save("release-selection:tv:1:" + digest, { selected, review, copies: [a, c] });
    save("release-selection:tv:2:" + digest, { selected, copies: [b] });
    save("release-selection:source:tv:9:" + digest, [a.id, b.id, c.id]);
    for (const item of [a, c]) save("cross-seed:selected-copy:" + item.id, item);
    const migrate = db.transaction(() => migrateSelectionStore(db));
    expect(() => migrate()).toThrow("Inconsistent selected copy evidence");
    expect(db.query("SELECT count(*) FROM app_state").values()).toEqual([[6]]);
    save("cross-seed:selected-copy:" + b.id, b);
    migrate();
    const store = new SelectionStore(db);
    expect(store.get("tv", 1, "pack")).toEqual({ selected, review, copies: [a, c] });
    expect(store.copy(b.id)).toEqual(b);
    expect(store.forSource(scope, 3, "pack")).toEqual([a, b, c]);
    expect(store.forSource(scope, 2, "pack")).toEqual([b, a, c]);
    expect(store.forSource({ ...scope, targetId: 10 }, 3, "pack")).toEqual([]);
    expect(db.query("SELECT key FROM app_state").values()).toEqual([["release-selection:book:unrelated"]]);
    expect(() => store.remember(scope, 1, selected, [copy(1, "d").offer, { ...a.offer, provider: "changed" }]))
      .toThrow("Copy identity changed");
    expect(store.forSource(scope, 3, "pack")).toEqual([a, b, c]);
  } finally {
    db.close();
  }
});
