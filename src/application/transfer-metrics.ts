import type { TransferMetricsStatus } from "../media/transfer-metrics-types";

type Counts = {
  books: number; ebooks: number; audiobooks: number; movies: number; shows: number; seasons: number; episodes: number;
};
type Window = { hours: 24 | 168 | 720 | 2160 };

export function publishedCounts(d: { published(): Counts }) {
  return d.published();
}

export function transferStatus(d: { savedMetrics(window: Window): TransferMetricsStatus }, window: Window) {
  return d.savedMetrics(window);
}

export function libraryInventory<Inventory extends { observedAt: string; complete: boolean }>(d: {
  measurePublished(): Promise<Inventory>;
}) {
  return d.measurePublished();
}
