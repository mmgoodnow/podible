import { stageHandoff } from "./rehearse-handoff";

// Prepare a standalone database, never swap live files or start dispatch.
const [app, journal, destination] = Bun.argv.slice(2);
if (!app || !journal || !destination || Bun.argv.length !== 5) {
  console.error("Usage: bun scripts/stage-handoff.ts APP_BACKUP EXECUTION_BACKUP NEW_DIRECTORY");
  process.exitCode = 2;
} else {
  try {
    console.log(JSON.stringify(await stageHandoff(app, journal, destination)));
  } catch (error) {
    const reason = error instanceof Error ? error.message : "";
    console.error(/^[A-Za-z ]{1,50}$/.test(reason) ? reason : "Invalid or changing backup pair");
    process.exitCode = 1;
  }
}
