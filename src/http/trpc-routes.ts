import { fetchRequestHandler } from "@trpc/server/adapters/fetch";
import { TRPCError } from "@trpc/server";
import { Hono } from "hono";
import { validMutationOrigin } from "../rpc/framework";

import type { RpcDispatcher } from "../runtime/rpc/dispatch";
import { appRouter } from "../trpc";
import type { HttpEnv } from "./middleware";

export function createTrpcRoutes(forRequest: RpcDispatcher) {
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
        return forRequest(request);
      },
    });
    response.headers.set("Cache-Control", response.headers.get("Content-Type")?.startsWith("text/event-stream")
      ? "no-store, no-transform" : "no-store");
    return response;
  });
  return app;
}
