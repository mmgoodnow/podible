import { $ } from "bun";

// Revision 61 already required a prepared SQLite installation. The older
// 38/56 bridge rehearsal is preserved in history/archive/check-worker-upgrade-92caa59b.ts.txt.
// Run it as scripts/check-worker-upgrade.ts on checkout 92caa59b with its matching fixtures.
await $`bun test test/integration/operation-upgrade.test.ts test/integration/architecture-handoff.test.ts`;
await import("./rehearse-operation-upgrade");
