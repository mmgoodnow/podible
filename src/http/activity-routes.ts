import { Hono, type Handler } from "hono";
import { refreshLibrary } from "../application/library-refresh";
import { validMutationOrigin } from "../rpc/framework";
import { requireAdminSession, requireAuthenticatedPageSession, type HttpEnv } from "./middleware";

export function refreshAction(access: Parameters<typeof refreshLibrary>[0]): Handler<HttpEnv> {
  return c => {
    if (!validMutationOrigin(c.req.raw)) return c.text("Forbidden", 403);
    const { jobId } = refreshLibrary(access);
    return c.redirect(`/ops?notice=${encodeURIComponent(`Queued library refresh job ${jobId}.`)}`, 303);
  };
}

export function createActivityRoutes(refresh: Parameters<typeof refreshLibrary>[0]): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedPageSession);
  app.get("/", (c) => c.redirect("/", 303));
  app.post("/refresh", requireAdminSession, refreshAction(refresh));
  return app;
}
