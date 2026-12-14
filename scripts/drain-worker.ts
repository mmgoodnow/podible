import { configDir } from "../src/config";
import { handoffFence } from "../src/runtime/handoff";

const fence = handoffFence(configDir);
const action = Bun.argv[2];
try {
  if (Bun.argv.length !== 3) throw new Error();
  if (action === "begin") fence.begin();
  else if (action === "resume") fence.resume();
  else if (action !== "status") throw new Error();
  console.log(fence.status());
} catch {
  console.error("Cannot change or read the drain fence. Check CONFIG_DIR and run drain-worker.ts status before retrying.");
  process.exitCode = 1;
}
