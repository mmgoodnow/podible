import { expect, test } from "bun:test";
import { matchBookTitle, titleBoundary } from "../../packages/engine-readers/book-titles";

function agrees(title: string, label: string, release?: string) {
  const name = "J Lane";
  const found = matchBookTitle(label, [title], [name]);
  return !!found && titleBoundary(found.before, found.after, name, release, found.name);
}

test("article placement and catalog version labels keep the original work and file positions", () => {
  for (const [title, label] of [
    ["Glass Mountain", "The Glass Mountain"],
    ["A Small Island", "Small Island, A - J Lane.epub"],
    ["Small Island", "A Small Island"],
    ["The Glass Mountain", "j-lane_the-glass-mountain.epub"],
    ["An Orchard", "j-lane_an-orchard.epub"],
    ["The Gardener’s Almanac", "j-lane_the-gardeners-almanac.epub"],
    ["Orchard Vol. I Part 2", "The Orchard Vol. 1 Part 2"],
    ["Orchard", "Orchard The Winter Saga, Book 3 (Unabridged).m4b"],
    ["Orchard", "An Orchard"],
    ["Ocean and Earth", "Ocean & Earth by J Lane"],
    ["The Orchard (version 2)", "Orchard"],
    ["The Orchard (version 2)", "The Orchard (version 2) by J Lane"],
    ["Orchard", "Orchard (updated version) by J Lane [English / M4B]"],
    ["Orchard", "J Lane - Orchard (Special Edition).epub"],
  ]) expect(agrees(title, label), label).toBe(true);
  expect(matchBookTitle("Orchard, The - Part 1.3.m4b", ["The Orchard"], ["J Lane"]))
    .toEqual({ name:"The Orchard", before:"", after:" - Part 1.3.m4b" });
  expect(matchBookTitle("An Orchard", ["An Orchard", "Orchard"], ["J Lane"])?.name).toBe("An Orchard");
  expect(matchBookTitle("Orchard", ["The Orchard", "An Orchard"], ["J Lane"])).toBeUndefined();
  expect(matchBookTitle("Orchard", ["Orchard (Version 2)", "Orchard (Version 3)"], ["J Lane"])).toBeUndefined();
  for (const [title, label] of [
    ["The Orchard", "An Orchard by J Lane"],
    ["Orchard (Version 2)", "Orchard (Version 3) by J Lane"],
    ["Orchard (Version 2)", "Orchard 2"],
    ["Orchard", "The Orchard Returns by J Lane"],
    ["Orchard", "Orchard, The - Wrong Writer.epub"],
    ["Orchard", "Other Writer - The Orchard.epub"],
    ["Orchard", "Other Writer - J Lane - The Orchard.epub"],
    ["Orchard", "Orchard J Lane by Another Writer.epub"],
    ["Orchard", "Orchard J Lane 2.m4b"],
    ["Orchard", "Orchard - Another Winter, Book 2.m4b"],
    ["Orchard Vol. II Part 2", "The Orchard Vol. 1 Part 2"],
    ["Orchard Vol. II Part 2", "The Orchard Vol. II Part 3"],
    ["Orchard", "The Orchard, Book 2.epub"],
    ["The Orchard II", "The Orchard by J Lane"],
    ["The Orchard, Expanded Edition", "Orchard by J Lane"],
  ]) expect(agrees(title, label),label).toBe(false);
});

test("a credited descriptive subtitle can be repeated in a filename without accepting arbitrary sequels", () => {
  const ad = "High Water: A True Story of Floods and Fire by J Lane [English / MP3]";
  expect(agrees("High Water",ad)).toBe(true);
  expect(agrees("High Water","High Water - A True Story of Floods and Fire.m4b",ad)).toBe(true);
  expect(agrees("High Water","High Water - A True Story of Floods and Fire.m4b")).toBe(false);
  expect(agrees("High Water","High Water: A World History by J Lane")).toBe(true);
  expect(agrees("High Water","High Water: How Rivers Shape Cities by J Lane")).toBe(true);
  for (const label of ["High Water: A True Story of Floods and Ice.m4b", "High Water: A True Story of Floods and Fire - Another Writer.m4b",
    "High Water: After the Flood by J Lane", "High Water: A Guide to the Novel by J Lane",
    "High Water: A World History by Another Writer", "High Water: A True Story of Book 2 by J Lane",
    "High Water: A World History", "High Water: A True Story of Floods and Fire Returns by J Lane"]) {
    expect(agrees("High Water",label,ad),label).toBe(false);
  }
  expect(agrees("High Water","High Water: A True Story of Book 2 by J Lane")).toBe(false);
  expect(agrees("High Water","High Water: A World History by Another Writer")).toBe(false);
  expect(agrees("High Water","High Water: After the Flood by J Lane")).toBe(false);
});

test("a marked series can repeat the title but cannot replace the title or a writing credit", () => {
  const release = "Orchard by J Lane [English / MP3]";
  for (const file of [
    "J Lane - [Orchard 01] - Orchard (retail).epub",
    "North Book 1 - Orchard.m4b",
    "Orchard Saga 1 - Orchard.m4b",
    "Orchard Book II of the Northern Trilogy (Unabridged).m4b",
  ]) expect(agrees("Orchard", file, release), file).toBe(true);
  expect(agrees("Orchard Book 2 - The Return", "Orchard Book 2 - The Return by J Lane")).toBe(true);
  const part = "Orchard Saga 1..Orchard 1 of 2.m4b";
  expect(agrees("Orchard", part, "Orchard (1 of 2) by J Lane [English / M4B]")).toBe(true);
  expect(matchBookTitle(part, ["Orchard"], ["J Lane"]))
    .toEqual({name:"Orchard",before:"Orchard Saga 1..",after:" 1 of 2.m4b"});
  for (const file of [
    "Other Writer - [Orchard 01] - Orchard.epub",
    "By Other Writer Book 1 - Orchard.m4b",
    "Orchard Saga 1 - Orchard by Other Writer.m4b",
    "Orchard Saga 1 - Orchard Returns.m4b",
    "[Orchard 01] - Something Else.epub",
    "North 1 - Orchard.m4b",
    "Orchard Another Winter, Book 1.m4b",
    "Orchard Book IIII of the Northern Trilogy.m4b",
  ]) expect(agrees("Orchard", file, release), file).toBe(false);
  const file = "North Book 1 - Orchard.m4b";
  expect(agrees("Orchard", file)).toBe(false);
  expect(agrees("Orchard", file, "Orchard Returns by J Lane")).toBe(false);
  expect(agrees("Orchard", file, "Orchard by Other Writer")).toBe(false);
});
