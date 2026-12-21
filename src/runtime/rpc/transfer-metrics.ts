import { libraryInventory, publishedCounts, transferStatus } from "../../application/transfer-metrics";
import { readLibraryInventory, type LibraryInventory } from "../../media/library-inventory";
import type { TransferMetricsRepo } from "../../media/transfer-metrics";
import { transferMetricsRouter } from "../../rpc/transfer-metrics-router";
import { bind, type RpcServices } from "./binding";

type Sources = Parameters<typeof readLibraryInventory>[0] & {
  transferMetrics: Pick<TransferMetricsRepo, "publishedCounts" | "status">;
};

export function bindings(source: Sources, _services: RpcServices) {
  const { routes } = transferMetricsRouter;
  return [
    bind(routes.published, publishedCounts, () => ({
      published() {
        const { books, ebooks, audiobooks, movies, shows, seasons, episodes } = source.transferMetrics.publishedCounts();
        return { books, ebooks, audiobooks, movies, shows, seasons, episodes };
      },
    })),
    bind(routes.status, transferStatus, () => ({ savedMetrics: window => source.transferMetrics.status(window) })),
    bind(routes.library, libraryInventory<LibraryInventory>, () => ({
      measurePublished: () => readLibraryInventory(source),
    })),
  ];
}
