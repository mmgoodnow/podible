import type { AppSettings } from "@podible/application/settings-schema";

type NotificationRequest = {
  title: string;
  message: string;
};
export type NotificationFetch = (url: string, init: RequestInit) => Promise<Response>;

const PUSHOVER_TIMEOUT_MS = 3_000;

function trimTo(value: string, max: number): string {
  const normalized = value.trim();
  if (normalized.length <= max) return normalized;
  return `${normalized.slice(0, Math.max(0, max - 1)).trimEnd()}…`;
}

export async function postPushoverMessage(
  pushover: AppSettings["notifications"]["pushover"],
  request: NotificationRequest,
  fetcher: NotificationFetch = fetch,
): Promise<Response> {
  const body = new URLSearchParams({
    token: pushover.apiToken.trim(),
    user: pushover.userKey.trim(),
    title: trimTo(request.title, 250),
    message: trimTo(request.message, 1024),
  });

  const signal = AbortSignal.timeout(PUSHOVER_TIMEOUT_MS);

  try {
    return await fetcher("https://api.pushover.net/1/messages.json", {
      method: "POST",
      redirect: "error",
      headers: {
        "Content-Type": "application/x-www-form-urlencoded",
      },
      body,
      signal,
    });
  } catch (error) {
    if (signal.aborted) {
      throw new Error(`Pushover request timed out after ${PUSHOVER_TIMEOUT_MS}ms`);
    }
    throw error;
  }
}
