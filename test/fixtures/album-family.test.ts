import { expect, test } from "bun:test";
import { drive, initial, isPublish, part, type Offer } from "./lifecycle-driver";

const first = part("z", [1], 2);
const second = part("a", [2], 2);
const play = (offers: Offer[]) => drive(initial(["item"], "require-end"), offers);

test("disc metadata determines playback order independently of listing order", () => {
  for (const offers of [[first, second], [second, first]]) {
    const result = play(offers);
    expect(result.actions.filter(isPublish).map(a => a.bindings.map(b => b.file))).toEqual([["z", "a"]]);
  }
});

test("partial, duplicated and conflicting pressings never become playable", () => {
  for (const offers of [[first], [first, part("a", [1], 2)], [first, part("a", [2], 3)],
    [first, part("a", [2], 2, "other")]]) {
    const result = play(offers);
    expect(result.ready).toEqual([]);
    expect(result.actions.some(isPublish)).toBe(false);
  }
});

test("a swapped, unrelated or substituted second disc fails after download", () => {
  for (const observed of [part("x", [1], 2).contributions, part("x", [2], 3).contributions,
    part("x", [2], 2, "bootleg").contributions, [{ item: "other" }] as const]) {
    const result = play([first, { ...second, observed }]);
    expect(result.adds).toEqual(["z", "a"]);
    expect(result.reasons.map(row => row.reason)).toContain("unverified");
    expect(result.actions.some(isPublish)).toBe(false);
  }
});

test("a continuous recording shares one file only across verified tracks", () => {
  const both: Offer = { id: "disc", contributions: [{ item: "opening" }, { item: "encore" }] };
  const play = (offer: Offer) => drive(initial(["opening", "encore"]), [offer]);
  const complete = play(both);
  expect(complete.actions.filter(isPublish).map(a => a.bindings[0].file)).toEqual(["disc", "disc"]);
  expect(complete.ready.map(v => v.item).sort()).toEqual(["encore", "opening"]);
  expect(play({ ...both, observed: [{ item: "opening" }] }).ready.map(v => v.item)).toEqual(["opening"]);
});
