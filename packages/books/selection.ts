import { inferLanguageFromReleaseTitles, normalizeLanguageCode } from "@podible/policy/language";
import type { AudioEdition } from "./performance";

type Format = "ebook" | "audio";
type Book = { title: string; author: string };
type Offer = { title: string; mediaType: Format };

type Manifestation = { label?: string | null; editionNote?: string | null; language?: string | null };

export function bookManifestation(parts: readonly Offer[], facts?: Manifestation | null) {
  const text = (value: unknown) => typeof value === "string" && value.trim() ? value.trim() : null;
  return {
    label: text(facts?.label),
    editionNote: text(facts?.editionNote),
    language: normalizeLanguageCode(facts?.language) ?? inferLanguageFromReleaseTitles(parts.map(part => part.title)),
  };
}

export function singleBookOffer<T extends Offer>(result: T) {
  return { manifestation: bookManifestation([result]), parts: [result] };
}

export function plainBookName(title: string, book: Book, media: Format, extension?: string): boolean {
  if (!book.title.trim() || !book.author.trim()) return false;
  const formats = extension ? [extension] : media === "ebook" ? ["epub", "pdf"] : ["audiobook m4b"];
  const normalize = (text: string) => text.normalize("NFC").toLowerCase().replace(/[ ._()[\]-]+/g, " ").trim();
  const identity = [`${book.title} ${book.author}`, `${book.title} by ${book.author}`, `${book.author} ${book.title}`];
  return identity.some(name => formats.some(format => normalize(title) === normalize(`${name} ${format}`)));
}

export function agreesWithAdvertisedPart({ title }: Offer, index: number, parts: readonly Offer[]): boolean {
  const numbered = /\b(?:part|pt)[ ._-]*(\d+)[ ._-]+of[ ._-]+(\d+)\b/i.exec(title);
  return !numbered || (Number(numbered[1]) === index + 1 && Number(numbered[2]) === parts.length);
}

function deterministicMediaCompatible(media: Format, title: string): boolean {
  const words = new Set(title.toLowerCase().replaceAll("e-book", "ebook").split(/[^a-z0-9]+/));
  const audio = ["m4b", "m4a", "mp3", "aac", "flac", "opus", "ogg", "wav", "audiobook", "audio"]
    .some((word) => words.has(word));
  const ebook = ["epub", "pdf", "mobi", "azw", "ebook", "djvu", "cbz", "cbr"]
    .some((word) => words.has(word));
  return media === "audio" ? !ebook || audio : !audio || ebook;
}

export function editionCandidates<T extends { result: Offer }>(offers: readonly T[], edition?: AudioEdition) {
  if (!edition) return offers.slice();
  const dramatized = /\b(?:graphic[ ._-]*audio|dramati[sz](?:ed|ation)|audio[ ._-]*drama)\b/i;
  const ranked = offers.filter(({ result }) => result.mediaType === "audio" && (edition === "narrated"
    ? !dramatized.test(result.title)
    : dramatized.test(result.title) || !/\b(?:read|narrated)[ ._-]+by\b/i.test(result.title)));
  if (edition === "dramatized") {
    ranked.sort((a, b) => Number(dramatized.test(b.result.title)) - Number(dramatized.test(a.result.title)));
  }
  return ranked;
}

export function clamp01(value: number): number {
  if (!Number.isFinite(value)) return 0;
  if (value < 0) return 0;
  if (value > 1) return 1;
  return value;
}

export function bestBookOffer<T extends Offer>(query: string, media: Format, offers: readonly { result: T; score: number }[]) {
  // Opposite-format title hints can constrain unattended fallback, never the
  // agent's evidence: inspection may establish that the provider mislabeled it.
  const [top, second] = offers.filter(({ result }) => deterministicMediaCompatible(media, result.title));
  if (!top) return { selections: [], confidence: 0, reason: "No matching search candidate" };
  const words = query
    .toLowerCase()
    .split(/\s+/)
    .filter(Boolean);
  const title = top.result.title.toLowerCase();
  const matched = words.length === 0 ? 1 : words.filter((word) => title.includes(word)).length / words.length;
  const gap = second ? top.score - second.score : 40;
  const gapNormalized = clamp01((gap + 20) / 120);
  const confidence = clamp01(0.25 + matched * 0.45 + gapNormalized * 0.3);
  return {
    selections: [singleBookOffer(top.result)],
    confidence,
    reason: `Top deterministic score=${top.score} gap=${second ? gap : "n/a"}`,
  };
}

type BookFile = {
  sourcePath: string;
  relativePath: string;
  size: number;
  ext: string;
  supportedAudio: boolean;
  supportedEbook: boolean;
};

export function supportsFormat(file: BookFile, media: Format) {
  return media === "audio" ? file.supportedAudio : file.supportedEbook;
}

export function singleBookFile(files: readonly BookFile[], media: Format, book: Book, releaseTitle?: string) {
  const [file] = files;
  if (files.length !== 1 || !file || file.size <= 0) return null;
  if (!(media === "ebook" ? [".epub", ".pdf"] : [".m4b"]).includes(file.ext)) return null;
  if (releaseTitle && !plainBookName(releaseTitle, book, media)) return null;
  return plainBookName(file.relativePath, book, media, file.ext.slice(1)) ? file : null;
}

export function preferredBookFiles(supported: readonly BookFile[], media: Format) {
  const pick = (files: BookFile[], confidence: number, reason: string) =>
    ({ selectedPaths: files.map(file => file.sourcePath), confidence, reason });
  if (!supported.length) return pick([], 0, "No supported files for media type");
  if (media === "ebook") {
    const epub = supported.find(file => file.ext === ".epub");
    if (epub) return pick([epub], supported.length === 1 ? 0.95 : 0.45, "Prefer EPUB for ebook import");
    const pdf = supported.find(file => file.ext === ".pdf");
    if (pdf) return pick([pdf], supported.length === 1 ? 0.9 : 0.45, "Selected first PDF candidate");
  }
  const m4 = supported.filter(file => [".m4b", ".m4a", ".mp4"].includes(file.ext));
  if (m4.length) {
    const largest = m4.reduce((a, b) => b.size > a.size ? b : a);
    return pick([largest], m4.length === 1 ? 0.9 : 0.5, "Prefer largest single-file m4* audio");
  }
  const mp3 = supported.filter(file => file.ext === ".mp3").sort((a, b) => a.sourcePath.localeCompare(b.sourcePath));
  if (mp3.length) return pick(mp3, mp3.length === 1 ? 0.85 : 0.45,
    mp3.length === 1 ? "Single MP3 file" : "Selected all MP3 parts");
  return pick([supported[0]], 0.35, "Fallback to first supported file");
}
