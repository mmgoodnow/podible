import { Database } from "bun:sqlite";
import { finalizeJobJournalMigration, openDatabase } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { installPreCutoverSchema } from "./pre-cutover";

// Both paths must enter through the normal application startup, including
// restarts after a previous release's database was staged offline.
export function application(file:string, layout:"fresh"|"converted") {
  if (layout==="converted") {
    using source = new Database(file);
    source.exec("PRAGMA foreign_keys=ON");
    installPreCutoverSchema(source);
    finalizeJobJournalMigration(source);
    convertApplication(source);
  }
  return openDatabase(file);
}
