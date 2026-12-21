import type { MediaType } from "../app-types";
import { ApplicationError } from "./error";
import { inspectImport, type ImportFile, type InspectFiles } from "./import";

type Plan = { bookId?: number; forceAgent?: boolean; priorFailure?: boolean };
type Book = { id: number; title: string; author: string };
type Lookup = { book(): Book | null };

function preferences(d: Lookup, input: Plan) {
  const book = input.bookId === undefined ? null : d.book();
  if (input.bookId !== undefined && !book) {
    throw new ApplicationError(-32000, "Book not found", { error: "not_found", bookId: input.bookId });
  }
  return { book, forceAgent: input.forceAgent ?? false, priorFailure: input.priorFailure ?? false };
}

type Search = { query: string; media: MediaType };
type SearchPlan = Lookup & {
  search(request: Search): Promise<number>;
  select(options: ReturnType<typeof preferences>): Promise<void>;
};

export async function planSearch(d: SearchPlan, input: Plan & Search) {
  const options = preferences(d, input);
  const resultCount = await d.search({ query: input.query, media: input.media });
  await d.select(options);
  return { resultCount };
}

type ImportPlan = Lookup & InspectFiles & {
  select(options: ReturnType<typeof preferences> & { mediaType: MediaType; files: ImportFile[] }): Promise<{
    selectedPaths: string[];
    confidence: number;
    mode: "deterministic" | "agent";
    trigger: "none" | "forced" | "prior_failure" | "low_confidence";
    reason: string;
    error: string | null;
  }>;
};

export async function planImport(d: ImportPlan, input: Plan & { path: string; mediaType: MediaType }) {
  const options = preferences(d, input);
  const { path, files } = await inspectImport({ inspect: d.inspect }, { path: input.path });
  const decision = await d.select({ ...options, mediaType: input.mediaType, files });
  return { path, fileCount: files.length, files, decision };
}
