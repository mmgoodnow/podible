// Review the plan against the existing application. Never write a History result.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import type { TRPCRouterRecord } from "@trpc/server";
import { acquisitionWork, reuseWork } from "../../src/db/lifecycle/acquisition-schedule";
import { serviceKinds } from "../../src/service-operations";
import { metricsKind } from "../../src/job-types";
import { jsonMethods } from "../../src/rpc/contracts";
import { appRouter } from "../../src/trpc";
import { inspectWrites, sources } from "../history/writers";

function verifyRequirements() {
  const rows = JSON.parse(readFileSync("scripts/history/requirements.json", "utf8"));
  const expected = rows.map((row: { id: string; requirement: string }) => "- " + row.id + ". " + row.requirement);
  const text = readFileSync("docs/lifecycle-requirements.md", "utf8");
  assert.deepEqual(text.split("\n").filter(line => /^- [A-Z]\d\d\./.test(line)), expected,
    "Product outcomes disagree with History");
}

async function verifyInventory() {
  const json = new Set(Object.keys(jsonMethods).filter(k => !jsonMethods[k].readOnly));
  assert.deepEqual(Object.keys(appRouter._def.lazy), [], "Load lazy routes before reviewing the inventory");
  const procedures: TRPCRouterRecord = appRouter._def.procedures;
  const web = new Set(Object.entries(procedures).filter(([name, proc]) => {
    assert(typeof proc === "function", "Unresolved procedure " + name);
    return proc._def.type === "mutation";
  }).map(([name]) => name));
  const { result } = await inspectWrites(sources());
  const writes = result.filter(w => w.table.startsWith("lifecycle_") ||
    ["jobs", "job_executions", "operations"].includes(w.table));
  const owners = new Set(writes.map(w => w.file.replace(/^packages\/lifecycle\//, "").replace(/\.ts$/, "")));
  const expected = {
    Service: serviceKinds,
    Operation: [metricsKind, acquisitionWork.kind, reuseWork.kind],
    Both: [...json].filter(k => web.has(k)),
    JSON: [...json].filter(k => !web.has(k)),
    tRPC: [...web].filter(k => !json.has(k)),
    Writer: [...owners],
  };

  // The public table is the reviewed allowlist. Preserve duplicates so they fail too.
  const table = readFileSync("docs/engine-entry-points.md", "utf8").split("\n");
  for (const [kind, names] of Object.entries(expected)) {
    const entries = table.filter(row => row.startsWith("| " + kind + " |"));
    const keys = entries.flatMap(row => {
      const [, , registered, owner, disposition] = row.split("|");
      assert(owner.trim() && (kind === "Writer" || disposition?.trim()), "Missing owner or disposition in " + row);
      return Array.from(registered.matchAll(/`([^`]+)`/g), m => m[1]);
    });
    assert.deepEqual(keys.sort(), [...names].sort(), kind + " inventory differs from the checkout");
  }
  console.log("Inventory checked:", serviceKinds.length, "services,", expected.Operation.length, "independent operations,",
    new Set([...json, ...web]).size, "RPC writes across both transports,", writes.length, "writes in", owners.size, "modules.");
}

function check(...cmd: string[]) {
  const result = Bun.spawnSync(cmd, { stdout: "inherit", stderr: "inherit" });
  if (!result.success) throw Error(cmd.join(" ") + " failed");
}

process.chdir(import.meta.dir + "/../..");
assert(process.argv.length === 2, "Run without arguments. See docs/engine-acceptance.md for individual checks.");
verifyRequirements();
check("node_modules/.bin/tsc", "-p", "docs/engine-contract");
await verifyInventory();
check("python3", "-B", "scripts/stage-0b/behavior/check.py");
check(process.execPath, "scripts/stage-0b/architecture/check.ts");
console.log("Stage 0B plan checked. This command cannot certify a replacement or a deployment.");
