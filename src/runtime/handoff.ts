import { lstatSync, mkdirSync, rmdirSync } from "node:fs";
import { join } from "node:path";

// Only an operator with write access to the configuration directory can
// request an outage. The fence survives both app and container restarts.
export const drainedExit = 75;
export function handoffFence(directory: string) {
  const request = join(directory, ".scheduler-drain");
  const receipt = join(request, "closed");
  function present(name: string) {
    try {
      if (lstatSync(name).isDirectory()) return true;
      throw new Error("Unexpected drain marker");
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
      throw error;
    }
  }
  function requested() { return present(request); }
  return {
    requested,
    begin() { mkdirSync(request, { mode: 0o700 }); },
    // Only the supervisor observes actual process exit. No receipt for a
    // forced shutdown, a crash, or a restart with a pre-existing request.
    exited(code: number) {
      if (code !== drainedExit || !requested()) return;
      mkdirSync(receipt, { mode: 0o700 });
    },
    status() {
      return !requested() ? "open" : present(receipt) ? "closed" : "unconfirmed";
    },
    resume() {
      if (!requested()) throw new Error("No drain requested");
      if (present(receipt)) rmdirSync(receipt);
      rmdirSync(request);
    },
  };
}
