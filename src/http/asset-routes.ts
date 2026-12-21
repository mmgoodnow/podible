import { Hono } from "hono";
import { createHash } from "node:crypto";
import { stat } from "node:fs/promises";
import type { BookCatalog } from "../library/book-catalog";
import type { bindAssetIndex, bindStream, bindChapters, bindTranscript, bindEbook } from "./asset-actions";
import { requireAuthenticatedRequest, type HttpEnv } from "./middleware";
import { jsonResponse, parseId } from "./route-helpers";

function contentDispositionAttachment(filename: string): string {
  const fallback = filename
    .normalize("NFKD")
    .replace(/[^\x20-\x7E]+/g, "")
    .replace(/[\\"]/g, "_")
    .trim() || "download";
  return `attachment; filename="${fallback}"; filename*=UTF-8''${encodeURIComponent(filename)}`;
}

export function createAssetsIndexRoutes(list: ReturnType<typeof bindAssetIndex>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/", (c) => {
    const bookId = parseId(c.req.query("bookId") ?? "");
    return c.json({ assets: list(bookId) });
  });
  return app;
}

export function createStreamRoutes(stream: ReturnType<typeof bindStream>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/m/:idPart", async (c) => {
    const manifestationId = parseId(c.req.param("idPart").split(".")[0] ?? "");
    return await stream(c.req.raw, manifestationId) ?? c.notFound();
  });
  return app;
}

export function createChaptersRoutes(read: ReturnType<typeof bindChapters>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/m/:idPart", async (c) => {
    const manifestationId = parseId(c.req.param("idPart").replace(/\.json$/i, ""));
    const chapters = await read(manifestationId);
    if (!chapters) {
      return c.json({ error: "not_found" }, 404);
    }
    return jsonResponse(c.req.raw, chapters);
  });
  return app;
}

export function createTranscriptsRoutes(transcript: ReturnType<typeof bindTranscript>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/m/:idPart", async (c) => {
    const manifestationId = parseId(c.req.param("idPart").replace(/\.json$/i, ""));
    const current = await transcript(manifestationId);
    if (!current) return c.json({ error: "not_found" }, 404);
    const file = Bun.file(current);
    if (!(await file.exists())) {
      return c.json({ error: "not_found" }, 404);
    }
    return new Response(file, {
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store",
      },
    });
  });
  return app;
}

export function createCoverRoutes({ catalog }: { catalog: Pick<BookCatalog, "getBookRow"> }): Hono<HttpEnv> {
  const cover = catalog.getBookRow.bind(catalog);
  const app = new Hono<HttpEnv>();
  app.use("*", async (c, next) => {
    await next();
    if (!c.res.headers.has("Cache-Control")) c.res.headers.set("Cache-Control", "no-store");
  });
  app.use("*", requireAuthenticatedRequest);
  app.get("/:idPart", async (c) => {
    const bookId = parseId(c.req.param("idPart").replace(/\.jpg$/i, ""));
    const book = cover(bookId);
    if (!book?.cover_path) {
      return c.notFound();
    }
    const url = new URL(c.req.url);
    const versions = url.searchParams.getAll("v");
    if (versions.length && (versions.length !== 1 || versions[0] !== book.updated_at)) {
      url.searchParams.set("v", book.updated_at);
      return new Response(null, { status: 307, headers: {
        Location: `${url.pathname}${url.search}`, "Cache-Control": "no-store",
      } });
    }
    const metadata = await stat(book.cover_path, { bigint: true }).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT" || error.code === "ENOTDIR") return null;
      throw error;
    });
    if (!metadata?.isFile()) {
      return c.notFound();
    }
    // Metadata is a weak validator, not a digest of image bytes. Never read the body for 304.
    const etag = `W/"${createHash("sha256").update(JSON.stringify([
      book.id, book.cover_path, book.updated_at, String(metadata.dev), String(metadata.ino),
      String(metadata.size), String(metadata.mtimeNs), String(metadata.ctimeNs),
    ])).digest("hex")}"`;
    const headers = {
      "Content-Type": book.cover_path.toLowerCase().endsWith(".png") ? "image/png" : "image/jpeg",
      "Cache-Control": versions.length ? "private, max-age=86400, must-revalidate" : "private, no-cache",
      Vary: "Cookie, Authorization", ETag: etag,
    };
    const condition = c.req.header("If-None-Match");
    if (condition?.trim() === "*" || condition?.split(",").some((tag) => tag.trim().replace(/^W\//, "") === etag.slice(2))) {
      return new Response(null, { status: 304, headers });
    }
    return new Response(Bun.file(book.cover_path), { headers });
  });
  return app;
}

export function createEbookRoutes(open: ReturnType<typeof bindEbook>): Hono<HttpEnv> {
  const app = new Hono<HttpEnv>();
  app.use("*", requireAuthenticatedRequest);
  app.get("/:assetId", async (c) => {
    const assetId = parseId(c.req.param("assetId"));
    const ebook = await open(assetId, c.req.method === "GET");
    if (!ebook) return c.notFound();
    return new Response(ebook.file, {
      headers: {
        "Content-Type": ebook.mime,
        "Content-Disposition": contentDispositionAttachment(ebook.name),
      },
    });
  });
  return app;
}
