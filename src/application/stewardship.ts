import type { output } from "zod";
import type { StewardshipCollectResult, StewardshipStatus, stewardshipStatusParamsSchema } from "../media/torrent-stewardship-types";

type Page = output<typeof stewardshipStatusParamsSchema>;

export function stewardshipStatus(d: { observations(page: Page): StewardshipStatus }, page: Page) {
  return d.observations(page);
}

export function collectStewardship(d: { collectBatch(operationId: string): Promise<StewardshipCollectResult> }, { operationId }: { operationId: string }) {
  return d.collectBatch(operationId);
}
