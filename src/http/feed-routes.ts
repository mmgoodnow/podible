import { Hono } from "hono";

import { buildJsonFeed, buildRssFeed } from "../library/feed";
import { requireAuthenticatedRequest, type HttpEnv } from "./middleware";

type FeedSource = Parameters<typeof buildRssFeed>[1] & {
  getSettings(): { feed: { title: string; author: string } };
};

export function bindFeed(source: FeedSource) {
  const { assets, catalog } = source;
  const reads = {
    assets: {
      editions(bookId: number) {
        const { audio } = assets.editions(bookId);
        return { audio: audio && { manifestation: audio.manifestation, containers: audio.containers } };
      },
      getAssetFiles: assets.getAssetFiles.bind(assets),
    },
    catalog: {
      listAllBooks: catalog.listAllBooks.bind(catalog),
      getBookRow: catalog.getBookRow.bind(catalog),
    },
  };
  return (request: Request, format: "rss" | "json") => {
    const { title, author } = source.getSettings().feed;
    const build = format === "rss" ? buildRssFeed : buildJsonFeed;
    return build(request, reads, title, author);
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
