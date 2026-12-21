import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";

import type { BookRow } from "../app-types";

type CoverBook = Pick<BookRow, "id" | "title" | "author">;

function sanitizePathSegment(value: string): string {
  const trimmed = value.trim();
  const sanitized = trimmed
    .replace(/[<>:"/\\|?*\u0000-\u001F]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  return sanitized || "Unknown";
}

export async function downloadCover(
  libraryRoot: string,
  book: CoverBook,
  coverUrl: string,
  filenamePrefix = "cover",
  active: () => void = () => {},
): Promise<string | null> {
  active();
  try {
    const response = await fetch(coverUrl, { method: "GET" });
    if (!response.ok) return null;
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (bytes.length === 0) return null;

    let ext = ".jpg";
    try {
      const parsed = new URL(coverUrl);
      const rawExt = path.extname(parsed.pathname).toLowerCase();
      if (rawExt === ".png") ext = ".png";
    } catch {
      // keep default extension
    }

    active();
    const bookDir = coverDirectoryForBook(libraryRoot, book);
    await mkdir(bookDir, { recursive: true });

    const coverPath = path.join(bookDir, `${filenamePrefix}${ext}`);
    active();
    await writeFile(coverPath, bytes);
    return coverPath;
  } catch {
    active();
    return null;
  }
}

export function coverDirectoryForBook(libraryRoot: string, book: CoverBook): string {
  return path.join(
    libraryRoot,
    sanitizePathSegment(book.author || "Unknown"),
    sanitizePathSegment(book.title || `book-${book.id}`)
  );
}
