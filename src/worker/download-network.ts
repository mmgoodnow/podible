// Probe only on recovery, not during healthy downloads. Any HTTPS response
// proves reachability, including a provider rejecting an anonymous request.
export function downloadNetworkProbe(request: typeof fetch = fetch) {
  let pending: Promise<boolean> | undefined;
  return () => {
    if (pending) return pending;
    const signal = AbortSignal.timeout(3_000);
    const probe = (url: string) => request(url, { method: "HEAD", redirect: "manual", credentials: "omit", signal });
    pending = Promise.any([probe("https://plex.tv/"), probe("https://api.themoviedb.org/")])
      .then(() => true, () => false)
      .finally(() => { pending = undefined; });
    return pending;
  };
}
