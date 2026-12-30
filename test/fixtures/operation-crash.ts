import { claimOperation } from "./operation-row";
import { Database } from "bun:sqlite";
import { OperationStore } from "../../src/db/operations";

const [, , path, crash] = process.argv;
const db = new Database(path!, { readwrite: true });
const ops = new OperationStore(db, () => {}, () => 100);
const claim = claimOperation(ops, "fixture", { concurrency: 1, leaseMs: 10 })!;
ops.checkpoint(claim, { cursor: 1 }, "publish");
ops.advance(claim, () => {
  db.exec("INSERT INTO effects VALUES ('published')");
  ops.checkpoint(claim, { cursor: 2 }, "record");
  if (crash === "during") process.kill(process.pid, "SIGKILL");
  return { to: "done" };
});
if (crash === "after") process.kill(process.pid, "SIGKILL");
