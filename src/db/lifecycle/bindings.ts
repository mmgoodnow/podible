import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { sourceOrigin } from "@podible/lifecycle/contributions";
import { bindBookSources } from "./file-proofs";

export function bindTransfer(db: Database, family: "movie" | "tv" | "book", attempt: number, torrent: number) {
  if (!db.inTransaction) throw new Error("Transfer binding requires a transaction");

  const transfer = db.query<{id:string;clientId:string;nativeId:string;offerKey:string},[number]>(
    "SELECT id,client_id AS clientId,native_id AS nativeId,offer_key AS offerKey FROM lifecycle_transfers WHERE registration_id=?").get(torrent);
  if (!transfer) throw new Error("Missing transfer registration");
  const id = family+":"+attempt;
  const offer = transfer.offerKey ? "offer:"+transfer.offerKey : undefined;
  const acquisition = family==="book" ? sourceOrigin(db,id).acquisition_id : id;
  new InventoryStore(db).assign(acquisition,transfer,family==="book" ? id : offer ?? null,new Date().toISOString(),offer);
  if (family==="book") bindBookSources(db,{acquisition});
}
