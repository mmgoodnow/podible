import { expect, test } from "bun:test";
import { managedRoots } from "../../src/media/formats";
import { formatJobs, libraryFormats } from "@podible/application/formats";
import { managedPaths } from "../../src/media/managed-storage";

test("registered formats keep their persisted folders and Transmission labels", () => {
  const expected = {
    movie: ["movies", "Podible Movies", "/base/objects", "/base/downloads"],
    tv: ["tv", "Podible TV", "/base/objects", "/base/downloads"],
    audio: ["books", "Podible Books", "/base/.podible/content", "/base/.podible/downloads"],
    ebook: ["books", "Podible Books", "/base/.podible/content", "/base/.podible/downloads"],
  };
  for (const media of libraryFormats) {
    const { rootId } = formatJobs[media];
    const { contentRoot, downloadRoot } = managedPaths(rootId, "/base");
    expect([rootId, managedRoots[rootId].label, contentRoot, downloadRoot]).toEqual(expected[media]);
  }
});
