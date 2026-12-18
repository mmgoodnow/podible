import { fetchRequestHandler } from "@trpc/server/adapters/fetch";
import { TRPCError } from "@trpc/server";
import { Hono } from "hono";
import { validMutationOrigin } from "../rpc/framework";
import type { BooksRepo } from "../repo";
import { appRouter } from "../trpc";
import type { HttpEnv } from "./middleware";

export function createTrpcRoutes(repo: BooksRepo, startTime: number, dependencies: {
  movieServices?: import("../movies/operations").MovieServices;
  bookTorrentClient?: import("../media/torrent-client").TorrentClient;
  acquisitionEvents?: import("../runtime/acquisition-events").AcquisitionEvents;
  acquisitionTransmission?: import("../rpc/admin-torrents").AdminTransmissionReader;
} = {}) {
  const app = new Hono<HttpEnv>();
  app.all("*", async (c) => {
    const request = c.req.raw;
    const response = await fetchRequestHandler({
      endpoint: "/api/trpc",
      req: request,
      router: appRouter,
      createContext: () => {
        if (request.method === "POST") {
          if (!validMutationOrigin(request)) {
            // Let tRPC encode both batch and non-batch errors for its clients.
            throw new TRPCError({ code: "FORBIDDEN", message: "Cross-origin mutation rejected" });
          }
        }
        return { ...dependencies, repo, startTime, request, session: c.get("session") };
      },
    });
    response.headers.set("Cache-Control", response.headers.get("Content-Type")?.startsWith("text/event-stream")
      ? "no-store, no-transform" : "no-store");
    return response;
  });
  return app;
}
