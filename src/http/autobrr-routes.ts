import { createHash, timingSafeEqual } from "node:crypto";
import { Hono } from "hono";
import { receiveRelease, type ReleaseIntake } from "../application/release-intake";
import { parseAutobrrRelease, type AutobrrConfig } from "../media/autobrr";
import { enqueueReleaseMatches } from "../media/enqueue-release-matches";
import type { HttpEnv } from "./middleware";

type Intake = ReleaseIntake<NonNullable<ReturnType<typeof parseAutobrrRelease>>["result"]>;
type WebhookIntake = Parameters<typeof enqueueReleaseMatches>[0] & Pick<Intake, "transaction"> & {
  readonly releaseInbox: Pick<Intake, "ensureFeed" | "ingest">;
};

export function createAutobrrRoutes(repo: WebhookIntake, config: AutobrrConfig) {
  const app = new Hono<HttpEnv>();
  const intake: Intake = {
    validate: body => parseAutobrrRelease(config, body),
    transaction: work => repo.transaction(work),
    ensureFeed: (...args) => { repo.releaseInbox.ensureFeed(...args); },
    ingest: (...args) => repo.releaseInbox.ingest(...args),
    match: (...args) => enqueueReleaseMatches({ createJob: input => repo.createJob(input) }, ...args),
  };
  const hash = (value: string) => createHash("sha256").update(value).digest();
  const expected = hash(config.authorization);
  app.post("/", async c => {
    if (!timingSafeEqual(hash(c.req.header("Authorization") ?? ""), expected)) return c.text("Unauthorized", 401);
    const maxBytes = 32 * 1024;
    if (Number(c.req.header("Content-Length")) > maxBytes) return c.text("Payload too large", 413);
    const reader = c.req.raw.body?.getReader();
    if (!reader) return c.text("Invalid JSON", 400);
    let body: unknown;
    try {
      const chunks: Uint8Array[] = [];
      let bytes = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        bytes += value.byteLength;
        if (bytes > maxBytes) return c.text("Payload too large", 413);
        chunks.push(value);
      }
      body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    } catch {
      return c.text("Invalid JSON", 400);
    } finally {
      await reader.cancel().catch(() => {});
    }
    receiveRelease(intake, body);
    return c.body(null, 204);
  });
  return app;
}
