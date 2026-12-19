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

function formatHints(media: Format, title: string) {
  const words = new Set(title.toLowerCase().replaceAll("e-book", "ebook").split(/[^a-z0-9]+/));
  const audio = ["m4b", "m4a", "mp3", "aac", "flac", "opus", "ogg", "wav", "audiobook", "audio"]
    .some((word) => words.has(word));
  const ebook = ["epub", "pdf", "mobi", "azw", "ebook", "djvu", "cbz", "cbr"]
    .some((word) => words.has(word));
  return media === "audio" ? {match:audio,other:ebook} : {match:ebook,other:audio};
}

type SearchOffer = {title:string; seeders?:number|null; sizeBytes?:number|null};
const collections = ["box set","collection","complete","omnibus","books 1-7","1-3","series"];

export function rankSearchResults<T extends SearchOffer>(query:string, media:Format, results:readonly T[]) {
  const needle = query.trim().toLowerCase();
  const words = needle.split(/\s+/).filter(Boolean);
  return results.map(result => {
    const title = result.title.toLowerCase();
    const {match,other} = formatHints(media,title);
    let score = (match ? 240 : 0) - (other ? 220 : 0);
    if (needle && title.includes(needle)) score += 80;
    if (words.length && words.every(word => title.includes(word))) score += 35;
    if (collections.some(marker => title.includes(marker))) score -= 120;
    score += Math.min(60,result.seeders ?? 0);
    if (typeof result.sizeBytes === "number" && Number.isFinite(result.sizeBytes))
      score -= Math.min(50,Math.round(result.sizeBytes / (200 * 1024 * 1024)));
    return {result,score};
  }).sort((a,b) => b.score - a.score ||
    (a.result.sizeBytes ?? Number.MAX_SAFE_INTEGER) - (b.result.sizeBytes ?? Number.MAX_SAFE_INTEGER));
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
  const [top, second] = offers.filter(({ result }) => {
    const {match,other} = formatHints(media,result.title);
    return match || !other;
  });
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
