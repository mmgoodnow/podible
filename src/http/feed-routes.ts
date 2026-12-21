import { Hono } from "hono";

import { buildJsonFeed, buildRssFeed } from "../library/feed";
import { requireAuthenticatedRequest, type HttpEnv } from "./middleware";

export function bindFeed(load: () => Parameters<typeof buildRssFeed>[1],
  metadata: () => { title: string; author: string }) {
  return (request: Request, format: "rss" | "json") => {
    const { title, author } = metadata();
    const build = format === "rss" ? buildRssFeed : buildJsonFeed;
    return build(request, load(), title, author);
  };
}

export function createFeedRoutes(feed: ReturnType<typeof bindFeed>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();

  app.use("/feed.xml", requireAuthenticatedRequest);
  app.use("/feed.json", requireAuthenticatedRequest);

  app.get("/feed.xml", c => feed(c.req.raw, "rss"));
  app.get("/feed.json", c => feed(c.req.raw, "json"));

  return app;
}
