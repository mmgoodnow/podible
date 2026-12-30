// Only the host knows registrations. Neither reader receives a policy or a service.
import type { BatchKey, Catalog, Field, FileInput, FileKey, FileReading, Hints, Id,
              ListingInput, ListingReading, Profile, Revision } from "./evidence"

export interface Reader {
  readListings(input: ListingInput, hints?: Hints<BatchKey>): ListingReading
  readFiles(input: FileInput, hints?: Hints<FileKey>): FileReading
}

export interface Registration {
  format: Id
  source?: Id // Resolved and validated by the host against its configured sources.
  playback?: "gap-free" | "require-end"
  catalog?: { family: Id, entries: readonly { catalogId: Id, catalog: Catalog }[] }
  schema: Revision
  readerVersion: Revision
  fields: readonly Field[]
  defaults: Readonly<Record<string, Profile>> & { default: Profile }
  reader: Reader
}
