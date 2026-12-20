import { dbSql, typedGet } from "@podible/database";
import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { sourceOrigin } from "@podible/lifecycle/contributions";
import { bindBookSources } from "./file-proofs";

export function bindTransfer(db: Database, family: "movie" | "tv" | "book", attempt: number, torrent: number) {
  if (!db.inTransaction) throw new Error("Transfer binding requires a transaction");

  const transfer = typedGet(db, dbSql.selectFrom("lifecycle_transfers")
    .select(["id", "client_id as clientId", "native_id as nativeId", "offer_key as offerKey"])
    .where("registration_id", "=", torrent).$narrowType<{ offerKey: string }>());
  if (!transfer) throw new Error("Missing transfer registration");
  const id = family+":"+attempt;
  const offer = transfer.offerKey ? "offer:"+transfer.offerKey : undefined;
  const acquisition = family==="book" ? sourceOrigin(db,id).acquisition_id : id;
  new InventoryStore(db).assign(acquisition,transfer,family==="book" ? id : offer ?? null,new Date().toISOString(),offer);
  if (family==="book") bindBookSources(db,{acquisition});
}
