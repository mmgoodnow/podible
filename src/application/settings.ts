import path from "node:path";
import type { LibraryFormat } from "@podible/application/formats";
import { ApplicationError } from "./error";

type Discovery = {
  state: "not-configured" | "available" | "unavailable";
  indexers: { id: number; name: string; search: LibraryFormat[]; feeds: LibraryFormat[]; retryAt: number | null }[];
  duplicates: { index: number; name: string }[];
};

export function listIndexers(d: { discover(): Promise<Discovery> }) {
  return d.discover();
}

export function readSettings(d: { readForResponse(): void }) {
  d.readForResponse();
}

type Preferences = { storageRoot?: string; delivery?: "dry-run" | "live"; lifecycleEnabled?: boolean };
type Replacement = Preferences & { lifecycleEnabled: boolean; keepEmail: boolean };
type Replace = {
  replace(decide: (current: Preferences, hasStorageHistory: () => boolean) => Replacement): void;
};

export function updateSettings(d: Replace, input: Preferences & { emailProvided: boolean }) {
  d.replace((current, hasStorageHistory) => {
    const root = input.storageRoot?.trim();
    if (root && (!path.isAbsolute(root) || path.resolve(root) === path.parse(root).root))
      throw new ApplicationError(-32602, "Choose an absolute library directory, not the filesystem root.");
    if (current.storageRoot && !root)
      throw new ApplicationError(-32602, "A library root cannot be cleared.");
    const storageRoot = root ? path.resolve(root) : undefined;
    if (storageRoot !== current.storageRoot && hasStorageHistory())
      throw new ApplicationError(-32602, "Changing the library root requires a storage migration.");
    return {
      storageRoot,
      delivery: input.delivery ?? current.delivery,
      lifecycleEnabled: input.lifecycleEnabled ?? current.lifecycleEnabled ?? false,
      keepEmail: !input.emailProvided,
    };
  });
}
