import { expect, test } from "bun:test";
import { postPushoverMessage } from "../../src/notify";
import { defaultSettings } from "@podible/application/settings";

test("Pushover aborts hung requests", async () => {
  const { pushover } = defaultSettings().notifications;
  await expect(postPushoverMessage(pushover, { title: "Test", message: "Test message" },
    async (_, {signal}) => new Promise<Response>((_, reject) => {
      if (!signal) return reject(new Error("missing abort signal"));
      signal.addEventListener("abort", () => reject(new Error("aborted")), {once:true});
    }))).rejects.toThrow("Pushover request timed out after 3000ms");
});
