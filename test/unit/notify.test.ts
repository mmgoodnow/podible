import { describe, expect, test } from "bun:test";

import { sendPushoverNotification } from "../../src/notify";
import { defaultSettings } from "@podible/application/settings";

describe("pushover notifications", () => {
  test("defaults to dry run even when an existing Pushover account is configured", async () => {
    const settings = defaultSettings({ notifications: { pushover: { enabled: true, apiToken: "token", userKey: "user" } } });
    const originalFetch = globalThis.fetch;
    globalThis.fetch = (async () => { throw new Error("Dry run attempted network delivery"); }) as unknown as typeof fetch;
    try {
      expect(await sendPushoverNotification(settings, { title: "Test", message: "No external delivery" }))
        .toEqual({ delivered: false, reason: "dry_run" });
    } finally {
      globalThis.fetch = originalFetch;
    }
  });

  test("times out hung requests", async () => {
    const settings = defaultSettings({
      notifications: {
        delivery: "live",
        pushover: {
          enabled: true,
          apiToken: "token",
          userKey: "user",
        },
      },
    });

    const originalFetch = globalThis.fetch;
    globalThis.fetch = ((async (_input: unknown, init?: RequestInit) => {
      const signal = init?.signal;
      return await new Promise<Response>((_resolve, reject) => {
        if (!signal) {
          reject(new Error("missing abort signal"));
          return;
        }
        signal.addEventListener(
          "abort",
          () => reject(new Error("aborted")),
          { once: true }
        );
      });
    }) as unknown) as typeof fetch;

    try {
      await expect(
        sendPushoverNotification(settings, {
          title: "Podible recovery failed",
          message: "Auto-acquire found no usable release",
        })
      ).rejects.toThrow("Pushover request timed out after 3000ms");
    } finally {
      globalThis.fetch = originalFetch;
    }
  });
});
