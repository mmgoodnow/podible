export function segment(value: string, fallback: string, limit = 100): string {
  const safe = value.normalize("NFC").replace(/[\\/:*?"<>|\x00-\x1f\x7f]/g, " ").replace(/\s+/g, " ").trim().replace(/[. ]+$/, "");
  let shortened = "";
  for (const character of safe) {
    if (Buffer.byteLength(shortened + character) > limit) break;
    shortened += character;
  }
  shortened = shortened.trim().replace(/[. ]+$/, "") || fallback;
  return shortened.toLowerCase().startsWith(".podible") ? `_${shortened}` : shortened;
}

const mpeg4 = (ext:string) => ext === ".m4b" || ext === ".m4a" || ext === ".mp4";

export function supportsAudio(ext: string): boolean {
  return ext === ".mp3" || mpeg4(ext);
}

export function supportsEbook(ext: string): boolean {
  return ext === ".epub" || ext === ".pdf";
}

// A bundle can be inspected for both items. Publication still requires a
// successful independent import for each, not just a plausible filename.
export function isBookBundle(extensions: readonly string[]) {
  return extensions.some(supportsAudio) && extensions.some(supportsEbook);
}

type Member = {ext:string; sourcePath:string; size:number};
type Format = "ebook" | "audio";

export function preferredBookFiles<T extends Member>(inventory:readonly T[], media:Format) {
  const pick = (files:T[], confidence:number, reason:string) => ({files,confidence,reason});
  if (media === "ebook") {
    const books = inventory.filter(file => supportsEbook(file.ext));
    const epub = books.find(file => file.ext === ".epub");
    if (epub) return pick([epub], books.length === 1 ? 0.95 : 0.45, "Prefer EPUB for ebook import");
    if (books.length) return pick([books[0]!], books.length === 1 ? 0.9 : 0.45, "Selected first PDF candidate");
  } else {
    const m4 = inventory.filter(file => mpeg4(file.ext));
    if (m4.length) {
      const largest = m4.reduce((a,b) => b.size > a.size ? b : a);
      return pick([largest], m4.length === 1 ? 0.9 : 0.5, "Prefer largest single-file m4* audio");
    }
    const mp3 = inventory.filter(file => file.ext === ".mp3").sort((a,b) => a.sourcePath.localeCompare(b.sourcePath));
    if (mp3.length) return pick(mp3, mp3.length === 1 ? 0.85 : 0.45,
      mp3.length === 1 ? "Single MP3 file" : "Selected all MP3 parts");
  }
  return pick([], 0, "No supported files for media type");
}

// Only a bad selection merits replacement. Storage and database failures are retryable.
export class ImportSelectionError extends Error {}

export function bookImport<T extends Member>(media:Format, inventory:T[], explicit:boolean) {
  const files = explicit ? inventory : preferredBookFiles(inventory,media).files;
  const first = files[0];
  if (media === "ebook") {
    if (explicit && files.length !== 1) throw new ImportSelectionError("Select exactly one ebook file");
    if (!first || !supportsEbook(first.ext)) throw new ImportSelectionError("No supported ebook files found for import");
    return {kind:"single" as const,files,mime:first.ext === ".epub" ? "application/epub+zip" : "application/pdf"};
  }
  if (!first) throw new ImportSelectionError("No supported audio files found for import");
  const mp4 = mpeg4(first.ext);
  if (files.some(file => !supportsAudio(file.ext) || mpeg4(file.ext) !== mp4))
    throw new ImportSelectionError("Select only MP3 files or only MPEG-4 audio files");
  return {kind:files.length === 1 ? "single" as const : "multi" as const, files, mime:mp4 ? "audio/mp4" : "audio/mpeg"};
}
