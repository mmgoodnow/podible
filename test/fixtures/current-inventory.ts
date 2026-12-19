import type { Database } from "bun:sqlite";
import { AttemptStore, DemandStore, VersionStore } from "@podible/lifecycle/store";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";

export function bookInventory(db = openDatabase(":memory:")) {
  db.transaction(() => {
    db.exec(`INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Atlas','Author','then','then');
      INSERT INTO lifecycle_works VALUES('book:7','books')`);
    for (const format of ["audio","ebook"])
      new DemandStore(db).identify("book:7",{id:format + ":7",format,policyKey:"default"});
  })();
  return db;
}

// Fixed catalog keys let tests distinguish recording ownership from destination policy.
export function videoTarget(db: Database, kind: "movie" | "tv", work: number, target: number,
  key: string, policy: unknown = defaultVideoQualityPolicy) {
  db.transaction(() => {
    const workId = kind + ":" + work, id = kind + ":" + target;
    db.run("INSERT OR IGNORE INTO lifecycle_works(id,family) VALUES(?,?)",[workId,kind === "movie" ? "movies" : "tv"]);
    new VersionStore(db).ensureScope(id);
    const column = kind === "movie" ? "movie_id" : "entry_id";
    db.run(`INSERT INTO ${kind}_target_keys(id,${column},policy_key,policy_json,created_at) VALUES(?,?,?,?,'then')`,
      [target,work,key,JSON.stringify(policy)]);
    if (kind === "movie") new DemandStore(db).identify(workId,{id,format:kind,policyKey:key});
  })();
}

export function videoAttempt(db: Database, kind: "movie" | "tv", target: number, id: number, reason = "initial") {
  db.transaction(() => {
    db.run(`INSERT INTO ${kind}_attempt_keys(id,target_id) VALUES(?,?)`,[id,target]);
    new AttemptStore(db).start({id:kind + ":" + id,reason,createdAt:"then",
      itemIds:kind === "movie" ? ["movie:" + target] : []});
  })();
}
