import type { Registration } from "../../../packages/engine/values/family";
import { audiobook, ebook } from "../../../packages/engine-readers/books";
import { movie } from "../../../packages/engine-readers/movies";
import { tv } from "../../../packages/engine-readers/tv";

// The dispatcher can run with only stored evidence and no registration lookup.
export const registrations: Readonly<Record<string, Registration>> = Object.freeze({ audiobook, ebook, movie, tv });

export function registrationFor(format: string, extra: readonly Registration[] = []): Registration {
  const registered = new Map(Object.entries(registrations));
  for (const entry of extra) {
    if (!entry.format.trim() || registered.has(entry.format)) throw Error("Ambiguous media format " + entry.format);
    registered.set(entry.format, entry);
  }
  const registration = registered.get(format);
  if (!registration) throw new Error("Unsupported media format " + format);
  return registration;
}
