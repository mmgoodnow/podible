import { expect, test } from "bun:test";
import { fileClaims } from "@podible/engine/rules";
import { drive, initial, isPublish, type Offer } from "../fixtures/lifecycle-driver";

const items = ["a", "b", "c"];
const shared = { id: "7", path: "combined", sizeBytes: 20 };
const separate = { id: "3", path: "separate", sizeBytes: 10 };
const claim = () => fileClaims(items, [shared, separate], file => file.id, { multipart: true });

test.each(["a", "b"])("a bad claim on %s rejects the whole shared assignment without claiming unrelated files", denied => {
  const assign = claim();
  const invalid = ["a", "b"].map(item => item === denied ? "outside" : item);
  expect(() => assign(shared.id, invalid)).toThrow("unknown or duplicate item");
  expect(assign.candidate(shared.id)).toEqual(shared);
  expect(assign(separate.id, ["c"])).toEqual(separate);
});

test("complete imports require the exact roster and preserve each item's file order", () => {
  const rows = [
    { itemId: "b", fileIds: ["3", "7"] },
    { itemId: "a", fileIds: ["7", "3"] },
  ];
  expect(() => claim().complete(rows)).toThrow("ambiguous");
  expect(() => claim().complete([...rows, rows[0]!])).toThrow("ambiguous");
  const complete = [...rows, { itemId: "c", fileIds: ["3"] }];
  expect(claim().complete(complete).map(row => row.files)).toEqual([[separate, shared], [shared, separate], [separate]]);
  expect(claim()(shared.id, ["a", "b"])).toEqual(shared);
});

test("an unverified shared file cannot publish either item or prevent an independent import", () => {
  const bad: Offer = { id: "shared", contributions: [{ item: "a" }, { item: "b" }], observed: [{ item: "unrelated" }] };
  const result = drive(initial(["a", "b", "c"]), [bad, { id: "separate", contributions: [{ item: "c" }] }]);
  expect(result.adds.sort()).toEqual(["separate", "shared"]);
  expect(result.ready.map(row => row.item)).toEqual(["c"]);
  expect(result.actions.filter(isPublish).map(a => a.bindings[0].file)).toEqual(["separate"]);
});
