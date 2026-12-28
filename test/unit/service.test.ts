import { describe, expect, test } from "bun:test";
import { defaultSettings } from "@podible/application/settings";
import { runSearch } from "../../src/library/service";

describe("search ranking", () => {
  test("penalizes box-set style matches", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async () =>
      new Response(
        `<?xml version="1.0"?>
<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>
  <item>
    <title>Dune [ENG / M4B]</title>
    <enclosure url="https://example.com/dune.torrent" length="100" />
    <torznab:attr name="infohash" value="0123456789abcdef0123456789abcdef01234567" />
    <torznab:attr name="seeders" value="5" />
  </item>
  <item>
    <title>Dune Complete Box Set [ENG / MP3]</title>
    <enclosure url="https://example.com/box.torrent" length="50" />
    <torznab:attr name="infohash" value="89abcdef0123456789abcdef0123456789abcdef" />
    <torznab:attr name="seeders" value="80" />
  </item>
</channel></rss>`,
        { headers: { "Content-Type": "application/rss+xml" } }
      )) as unknown) as typeof fetch;

    try {
      const settings = defaultSettings({
        torznab: [{ name: "mock", baseUrl: "http://mock.local" }],
      });
      const ranked = await runSearch(settings, { query: "Dune", media: "audio" });
      expect(ranked).toHaveLength(2);
      expect(ranked[0]?.title).toBe("Dune [ENG / M4B]");
      expect(ranked[1]?.title).toContain("Box Set");
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("ranks requested media first without withholding other evidence from the agent", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async () =>
      new Response(
        `<?xml version="1.0"?>
<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>
  <item>
    <title>Great Big Beautiful Life by Emily Henry [ENG / EPUB]</title>
    <enclosure url="https://example.com/epub.torrent" length="100" />
    <torznab:attr name="infohash" value="0123456789abcdef0123456789abcdef01234567" />
    <torznab:attr name="seeders" value="900" />
  </item>
  <item>
    <title>Great Big Beautiful Life by Emily Henry [ENG / M4B]</title>
    <enclosure url="https://example.com/m4b.torrent" length="100" />
    <torznab:attr name="infohash" value="89abcdef0123456789abcdef0123456789abcdef" />
    <torznab:attr name="seeders" value="1" />
  </item>
</channel></rss>`,
        { headers: { "Content-Type": "application/rss+xml" } }
      )) as unknown) as typeof fetch;

    try {
      const settings = defaultSettings({
        torznab: [{ name: "mock", baseUrl: "http://mock.local" }],
      });

      const audio = await runSearch(settings, { query: "Great Big Beautiful Life Emily Henry", media: "audio" });
      expect(audio).toHaveLength(2);
      expect(audio[0]?.title).toContain("/ M4B");
      expect(audio[1]?.title).toContain("/ EPUB");

      const ebook = await runSearch(settings, { query: "Great Big Beautiful Life Emily Henry", media: "ebook" });
      expect(ebook).toHaveLength(2);
      expect(ebook[0]?.title).toContain("/ EPUB");
      expect(ebook[1]?.title).toContain("/ M4B");
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("keeps category-scoped results whose titles omit format markers", async () => {
    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async () =>
      new Response(
        `<?xml version="1.0"?>
<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>
  <item>
    <title>Foundation by Isaac Asimov</title>
    <enclosure url="https://example.com/foundation.torrent" length="100" />
    <torznab:attr name="seeders" value="20" />
  </item>
  <item>
    <title>Foundation by Isaac Asimov [ENG / EPUB]</title>
    <enclosure url="https://example.com/foundation-epub.torrent" length="100" />
    <torznab:attr name="seeders" value="1" />
  </item>
  <item>
    <title>Foundation by Isaac Asimov [ENG / M4B]</title>
    <enclosure url="https://example.com/foundation-m4b.torrent" length="100" />
  </item>
</channel></rss>`,
        { headers: { "Content-Type": "application/rss+xml" } }
      )) as unknown) as typeof fetch;

    try {
      const settings = defaultSettings({
        torznab: [{ name: "mock", baseUrl: "http://mock.local", categories: { ebook: "7000" } }],
      });
      const ebook = await runSearch(settings, { query: "Foundation Isaac Asimov", media: "ebook" });
      expect(ebook.map((result) => result.title)).toEqual([
        "Foundation by Isaac Asimov [ENG / EPUB]",
        "Foundation by Isaac Asimov",
        "Foundation by Isaac Asimov [ENG / M4B]",
      ]);
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

});
