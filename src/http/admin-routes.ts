import { Hono } from "hono";

import { selectPlexServer } from "../application/plex-selection";
import { validMutationOrigin } from "../rpc/framework";
import { requireAdminSession, type HttpEnv } from "./middleware";
import { formString } from "./route-helpers";
import type { BuildInfo } from "../build-info";
import { refreshAction } from "./activity-routes";

export function createAdminRoutes(refresh: Parameters<typeof refreshAction>[0],
  selection: () => Parameters<typeof selectPlexServer>[0],
  _startTime: number, _buildInfo: BuildInfo | null): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();

  app.use("*", async (c, next) => {
    c.header("Cache-Control", "no-store");
    await next();
  });

  for (const [legacy, canonical] of [
    ["/", "/settings"], ["/settings", "/settings"], ["/users", "/users"], ["/plex", "/settings"],
    ["/ops", "/ops"], ["/jobs", "/ops"], ["/downloads", "/ops"], ["/content", "/ops"],
  ]) {
    app.get(legacy, requireAdminSession, (c) => c.redirect(`${canonical}${new URL(c.req.url).search}`, 303));
  }

  app.post("/plex/select", requireAdminSession, async (c) => {
    if (!validMutationOrigin(c.req.raw)) return c.text("Forbidden", 403);
    const access = selection();
    const body = await c.req.parseBody();
    const machineId = formString(body, "machineId").trim();
    if (!machineId) {
      return c.redirect("/settings?plex_error=Missing%20machine%20id", 303);
    }
    const result = await selectPlexServer(access, machineId);
    if (result.status !== "selected")
      return c.redirect("/settings?plex_error=Reload%20Plex%20server%20discovery", 303);
    return c.redirect("/settings?plex_notice=Selected%20server.", 303);
  });

  app.post("/refresh", requireAdminSession, refreshAction(refresh));

  return app;
}
