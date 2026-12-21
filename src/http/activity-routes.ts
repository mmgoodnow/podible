import { Hono, type Handler } from "hono";
import { bindLibraryRefresh, refreshLibrary, type LibraryRefreshStore } from "../application/library-refresh";
import { validMutationOrigin } from "../rpc/framework";
import { requireAdminSession, requireAuthenticatedPageSession, type HttpEnv } from "./middleware";

export function refreshAction(store: LibraryRefreshStore): Handler<HttpEnv> {
  const access = bindLibraryRefresh(store);
  return c => {
    if (!validMutationOrigin(c.req.raw)) return c.text("Forbidden", 403);
    const { jobId } = refreshLibrary(access);
    return c.redirect(`/ops?notice=${encodeURIComponent(`Queued library refresh job ${jobId}.`)}`, 303);
  };
}

export function createActivityRoutes(repo: LibraryRefreshStore): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedPageSession);
  app.get("/", (c) => c.redirect("/", 303));
  app.post("/refresh", requireAdminSession, refreshAction(repo));
  return app;
}
