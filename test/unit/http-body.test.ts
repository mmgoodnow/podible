import { expect, test } from "bun:test";
import { boundedBytes } from "../../src/integrations/http-body";

test("bounded HTTP reads accept the exact limit and release the stream", async () => {
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(Uint8Array.of(1));
      controller.enqueue(Uint8Array.of(2, 3));
      controller.close();
    },
  });
  expect(await boundedBytes(body, 3)).toEqual(Buffer.from([1, 2, 3]));
  expect(body.locked).toBe(false);
});

test("chunked overflow cancels the producer without replacing the provider error", async () => {
  const oversized = new Error("provider limit");
  let cancelled = false;
  const body = new ReadableStream<Uint8Array>({
    pull(controller) { controller.enqueue(Uint8Array.of(1, 2)); },
    cancel() {
      cancelled = true;
      throw new Error("private upstream failure");
    },
  });
  await expect(boundedBytes(body, 3, { overflow: () => oversized })).rejects.toBe(oversized);
  expect(cancelled).toBe(true);
  expect(body.locked).toBe(false);
});

test("abort cannot turn a stalled partial HTTP read into a complete response", async () => {
  const controller = new AbortController();
  const pending = Promise.withResolvers<void>();
  let cancelled = false;
  const body = new ReadableStream<Uint8Array>({
    start(stream) { stream.enqueue(Uint8Array.of(1)); },
    pull() { pending.resolve(); },
    cancel() { cancelled = true; },
  });
  const read = boundedBytes(body, 3, { signal: controller.signal });
  await pending.promise;
  controller.abort(new Error("deadline"));
  await expect(read).rejects.toThrow("deadline");
  expect(cancelled).toBe(true);
  expect(body.locked).toBe(false);
});
