import { expect, test } from "bun:test";
import { fileClaims } from "@podible/engine/rules";

test("one file can fill two episodes, one book can span files, but neither can claim another item", () => {
  const episode = { media: "tv", id: 1 }, second = { media: "tv", id: 2 };
  const audio = { media: "audio", id: 1 };
  const files = [{ index: 1 }, { index: 2 }];
  const claim = fileClaims([episode, second], files, file => file.index);
  expect(() => claim(1, [audio])).toThrow("item");
  expect(() => claim(1, [episode, episode])).toThrow("item");
  expect(claim(1, [episode, second])).toBe(files[0]);
  expect(() => claim(2, [second])).toThrow("item");
  const parts = fileClaims([audio], files, file => file.index, { multipart: true });
  expect(parts(2, [audio])).toBe(files[1]);
  expect(() => parts(2, [audio])).toThrow("file");
  expect(() => parts(1, [{ media: "ebook", id: 1 }])).toThrow("item");
  expect(parts(1, [audio])).toBe(files[0]);
});

test("ambiguous input identities fail before the first file can be claimed", () => {
  const item = { media: "movie", id: 1 };
  expect(() => fileClaims([item], [1, 1], index => index)).toThrow("duplicate file");
  expect(() => fileClaims([item, item], [1], index => index)).toThrow("duplicate item");
});
