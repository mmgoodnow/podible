/// <reference path="../../web/src/css.d.ts" />
import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { ReleaseHistory } from "../../web/src/admin";

test("Activity omits the disclosure when no release choices were recorded", () => {
  expect(renderToStaticMarkup(<ReleaseHistory />)).toBe("");
  expect(renderToStaticMarkup(<ReleaseHistory decisions={[]} />)).toBe("");
});

test("release choices stay collapsed and distinguish permission to retry from an actual selection", () => {
  const html = renderToStaticMarkup(<ReleaseHistory decisions={[
    { at: "2026-12-15T12:02:00Z", outcome: "stop", reason: "wrong-file", items: 1 },
    { at: "2026-12-15T12:01:00Z", outcome: "selected", reason: null, items: 1 },
    { at: "2026-12-15T12:00:00Z", outcome: "next", reason: "coverage", items: 3 },
  ]} />);
  expect(html).toContain("<details><summary>Recent release choices</summary>");
  expect(html).toContain("File did not match the request. No replacement allowed.");
  expect(html).toContain("Release did not cover the full request. Podible could try another release.");
  expect(html).toContain("3 items");
  expect(html).toContain("Release selected.");
  expect(html.indexOf("No replacement")).toBeLessThan(html.indexOf("Release selected"));
  expect(html.indexOf("Release selected")).toBeLessThan(html.indexOf("Podible could try"));
  expect(html).not.toMatch(/wrong-file|coverage|will retry|tried another/i);
});
