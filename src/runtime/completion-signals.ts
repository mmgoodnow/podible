import { mkdirSync, readdirSync, unlinkSync, watch, type FSWatcher } from "node:fs";

const torrentEvent = /^([0-9a-f]{40}|[0-9a-f]{64})\.[A-Za-z0-9]+\.done$/;

/** Watch first, then drain, so an event written during startup cannot fall in a gap. */
export function watchTorrentCompletions(directory: string, signal: (key: string, prefix?: boolean) => Promise<void>,
  onError: () => void) {
  let watcher: FSWatcher | undefined;
  let stopped = false, dirty = false;
  let running: Promise<void> | undefined;
  let retry: ReturnType<typeof setTimeout> | undefined;
  const recover = () => {
    if (stopped || retry) return;
    onError();
    watcher?.close();
    retry = setTimeout(() => { retry = undefined; start(); }, 1000);
    retry.unref();
  };
  const drain = () => {
    dirty = true;
    if (running || stopped) return;
    running = (async () => {
      while (dirty && !stopped) {
        dirty = false;
        for (const name of readdirSync(directory)) {
          if (stopped) return;
          const match = torrentEvent.exec(name);
          if (match) await signal("torrent:" + match[1]);
          else if (/^reset\.[0-9a-f]{16}\.done$/.test(name)) await signal("torrent:", true);
          else continue;
          unlinkSync(directory + "/" + name);
        }
      }
    })().catch(recover).finally(() => {
      running = undefined;
      if (dirty && !retry) drain();
    });
  };
  const start = () => {
    try {
      mkdirSync(directory, { recursive: true, mode: 0o700 });
      watcher = watch(directory, { persistent: false }, drain);
      watcher.on("error", recover);
      // The daemon may have stopped between completing the file and running its hook.
      void signal("torrent:", true).then(drain, recover);
    } catch { recover(); }
  };
  start();
  return async () => {
    stopped = true;
    clearTimeout(retry);
    watcher?.close();
    await running;
  };
}
