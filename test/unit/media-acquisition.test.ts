import { expect, test } from "bun:test";
import { acceptCandidate, admitItem, candidateRejection, fileClaims, resolveReleaseIndexes } from "@podible/engine/rules";
import { bookDemand } from "../../src/worker/book-demand";

test("compare the former feed admission rules across presence, demand and manual choice", () => {
  const bits = [false, true];
  for (const requested of bits) for (const evicted of bits) for (const available of bits) {
    for (const media of ["tv", "movie"]) {
      const item = { media, id: 1 };
      const admitted = admitItem({ item, evicted,
        claims: requested ? [{ source: "direct", requestId: 1, userId: 2, createdAt: "2026-01-01" }] : [],
      }, { available, allowReplacement: () => media === "movie" });
      const previous = requested && !evicted && (media === "movie" || !available);
      expect(!!admitted).toBe(previous);
      if (admitted) expect(admitted.item).toEqual(item);
    }
  }
  for (const media of ["audio", "ebook"] as const) for (const manual of bits)
    for (const canReview of bits) for (const imported of bits) {
      const book = {
        addedByUserId: null, addedAt: "2026-01-01",
        id: 1,
        audioStatus: media === "audio" && imported ? "imported" : "wanted",
        ebookStatus: media === "ebook" && imported ? "imported" : "wanted",
      } as const;
      const admitted = bookDemand({ getJsonState: <T>() => manual ? 1 as T : null,
        catalog: { claims: () => [{ source: "library", userId: null, createdAt: book.addedAt }] } }, book, media, canReview);
      expect(!!admitted).toBe(!imported || (canReview && !manual));
    }
});

test("incomplete release evidence may justify inspection but never activation", () => {
  for (const eligibility of ["eligible", "ineligible", "needs-verification"] as const)
    for (const improves of [false, true]) for (const blocked of [false, true]) {
      const facts = { eligibility, blocked, improvesOrRepairs: () => improves };
      expect(acceptCandidate("release", facts)).toBe(!blocked && eligibility !== "ineligible" &&
        (eligibility !== "eligible" || improves));
      expect(acceptCandidate("imported", facts)).toBe(!blocked && eligibility === "eligible" && improves);
    }
});

test("known downgrades never justify a transfer; uncertainty cannot authorize replacement", () => {
  for (const improvement of ["better","equal","worse","unknown"] as const) {
    const uncertain = { eligibility:"needs-verification" as const,improvement };
    expect(candidateRejection("release",true,uncertain) === null).toBe(["better","unknown"].includes(improvement));
    expect(candidateRejection("imported",true,uncertain)).not.toBeNull();
    expect(candidateRejection("imported",true,{ eligibility:"eligible",improvement }) === null).toBe(improvement === "better");
    expect(candidateRejection("imported",false,{ eligibility:"eligible",improvement })).toBeNull();
    expect(candidateRejection("release",false,{ eligibility:"ineligible",improvement })).toBe("unsupported");
  }
});

test("a follow-up search can add a release, but a decision cannot invent or reuse indexes", () => {
  const offers = [{ id: 5 }];
  expect(() => resolveReleaseIndexes(offers, [1])).toThrow("unknown");
  offers.push({ id: 7 });
  const claimed = new Set<number>();
  expect(resolveReleaseIndexes(offers, [1], claimed)[0]).toBe(offers[1]);
  expect(() => resolveReleaseIndexes(offers, [1], claimed)).toThrow("unique");
  expect(() => resolveReleaseIndexes(offers, [-1])).toThrow("unknown");
  expect(() => resolveReleaseIndexes(offers, [0.5])).toThrow("unknown");
});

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
