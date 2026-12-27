import path from "node:path";
import type { MediaType, ReleaseRow } from "../app-types";
import { ApplicationError } from "./error";
import { uniqueManualInfoHash } from "./playback";

export type ImportFile = {
  sourcePath: string;
  relativePath: string;
  ext: string;
  size: number;
  mtimeMs: number;
  supportedAudio: boolean;
  supportedEbook: boolean;
};

export function reconcileImports(d: { enqueueReconciliation(): number }) {
  return { jobId: d.enqueueReconciliation() };
}

export type InspectFiles = { inspect(path: string): Promise<ImportFile[]> };

export async function inspectImport(d: InspectFiles, input: { path: string }) {
  const source = input.path.trim();
  return { path: source, files: await d.inspect(source) };
}

type ManualImport = {
  bookId: number;
  mediaType: MediaType;
  path: string;
  selectedPaths?: string[];
  title?: string;
};

type ManualPorts = {
  bookExists(): boolean;
  verifyFiles(source: string, paths?: string[]): Promise<void>;
  enqueueVerified(title: string, localKey: string): { release: ReleaseRow; jobId: number };
};

export async function manualImport(d: ManualPorts, input: ManualImport) {
  if (!d.bookExists()) {
    throw new ApplicationError(-32000, "Book not found", { error: "not_found", bookId: input.bookId });
  }
  const source = input.path.trim();
  const title = input.title?.trim() || path.basename(source);
  await d.verifyFiles(source, input.selectedPaths);
  return d.enqueueVerified(title, uniqueManualInfoHash(input.bookId, input.mediaType, source));
}

export async function processLocalFiles(d: { importVerified(): Promise<void> }, _input: undefined) {
  await d.importVerified();
  return "done" as const;
}
