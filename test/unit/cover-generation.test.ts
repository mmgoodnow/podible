import { forBindCoverQueue } from "../fixtures/inputs";
import { describe, expect, test } from "bun:test";
import { Database } from "bun:sqlite";

import { initializeApplication } from "../../src/db";
import {
  buildGeneratedCoverPrompt,
  createAiBadgePam,
  queueMissingCoverGeneration,
  watermarkGeneratedCover,
} from "../../src/library/cover-generation";
import { bindCoverQueue } from "../../src/library/hydration-source";
import { testStores, type TestStores } from "../fixtures/stores";

function setupRepo(): { db: Database; repo: TestStores } {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  return { db, repo };
}

describe("generated cover art", () => {
  test("prompt includes rich book metadata and forbids cover text", () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Hyperion", author: "Dan Simmons" });
      repo.catalog.updateBookMetadata(book.id, {
        publishedAt: "1989",
        language: "eng",
        descriptionHtml: "<p>A pilgrimage across a distant world to face the Shrike.</p>",
        identifiers: { openlibrary: "/works/OL45804W" },
      });

      const prompt = buildGeneratedCoverPrompt(repo.catalog.getBookRow(book.id)!, "Kindling");

      expect(prompt).toContain("Title: Hyperion");
      expect(prompt).toContain("Author: Dan Simmons");
      expect(prompt).toContain("A pilgrimage across a distant world");
      expect(prompt).toContain("/works/OL45804W");
      expect(prompt).toContain("Do not include readable text");
      expect(prompt).toContain("Do not imitate a known published cover");
    } finally {
      db.close();
    }
  });

  test("queues one missing-cover generation job only when OpenAI is configured", () => {
    const { db, repo } = setupRepo();
    try {
      const book = repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });

      expect(queueMissingCoverGeneration(bindCoverQueue(forBindCoverQueue(repo), book.id))).toBeNull();

      repo.settings.updateSettings({
        ...repo.settings.ensureSettings(),
        agents: {
          ...repo.settings.ensureSettings().agents,
          apiKey: "test-key",
        },
      });

      const first = queueMissingCoverGeneration(bindCoverQueue(forBindCoverQueue(repo), book.id));
      const second = queueMissingCoverGeneration(bindCoverQueue(forBindCoverQueue(repo), book.id));
      expect(first?.type).toBe("cover_generation");
      expect(second?.id).toBe(first?.id);
      expect(repo.jobs.listJobsByType("cover_generation")).toHaveLength(1);

      repo.catalog.updateBookMetadata(book.id, { coverPath: "/tmp/cover.jpg" });
      expect(queueMissingCoverGeneration(bindCoverQueue(forBindCoverQueue(repo), book.id))).toBeNull();
    } finally {
      db.close();
    }
  });

  test("renders a translucent AI badge onto generated cover bytes", async () => {
    const output = await watermarkGeneratedCover(createSolidPpm(320, 480));

    expect(output.subarray(0, 3).equals(Buffer.from([0xff, 0xd8, 0xff]))).toBe(true);
    expect(output.length).toBeGreaterThan(1_000);

    const badge = createAiBadgePam();
    expect(badge.subarray(0, 2).toString("ascii")).toBe("P7");
    expect(badge.indexOf(Buffer.from("TUPLTYPE RGB_ALPHA"))).toBeGreaterThan(-1);
  });
});

function createSolidPpm(width: number, height: number): Buffer {
  const header = Buffer.from(`P6\n${width} ${height}\n255\n`, "ascii");
  const pixels = Buffer.alloc(width * height * 3);
  for (let offset = 0; offset < pixels.length; offset += 3) {
    pixels[offset] = 180;
    pixels[offset + 1] = 104;
    pixels[offset + 2] = 72;
  }
  return Buffer.concat([header, pixels]);
}
