import { ApplicationError } from "./error";

type Page = { source: "all" | "books" | "screen"; offset: number; limit: number };
type RecordOnly = { recordOnly: true; filesDeleted: false };

export function previewRetirement<Preview extends RecordOnly>(d: { reviewOrphans(page: Page): Preview }, page: Page) {
  return d.reviewOrphans(page);
}

export function retirementIntent<Intent extends RecordOnly>(d: { findIntent(id: string): Intent | null }, { operationId }: { operationId: string }) {
  const intent = d.findIntent(operationId);
  if (!intent) throw new ApplicationError(-32602, "Torrent retirement intent not found");
  return intent;
}
