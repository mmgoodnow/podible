import { join } from "node:path";
import { lstatSync, mkdirSync, readFileSync, readdirSync, realpathSync, writeFileSync } from "node:fs";
import { z } from "zod";
import type { linkedFamilies } from "../media/formats";
import { selection } from "@podible/application/item-command";
import { type ItemFamily, type ItemServices } from "../media/item-family";
import { transmissionRetirementDaemon } from "../media/torrent-retirement-transmission";

export function bindCatalogs({descriptors,clients}:typeof linkedFamilies) {
  const families = descriptors.filter((entry):entry is ItemFamily => "sources" in entry);
  const discover:ItemServices["discover"] = async scope => {
    if (!clients) throw Error("Missing catalog clients");
    return selection.array().parse(await clients.indexer.search(scope));
  };
  return {families,discover,client:clients && {id:clients.client.id},storage:clients && itemStorage(clients.root)};
}

export function itemStorage(root:string) {
  const base = realpathSync(root);
  return {contentRoot:join(base,"item-content"),downloadRoot:join(base,"downloads")};
}

export function bindItemServices(linked:typeof linkedFamilies):ItemServices|undefined {
  if (!linked.clients) return;
  const {families,discover} = bindCatalogs(linked);
  const {root,client,transmission,indexer,publisher} = linked.clients;
  const storage = itemStorage(root);
  const marker = join(storage.contentRoot,".podible-content.json");
  mkdirSync(storage.contentRoot,{recursive:true});
  if (realpathSync(storage.contentRoot) !== storage.contentRoot) throw Error("Redirected item storage");
  if (!readdirSync(storage.contentRoot).length)
    writeFileSync(marker,JSON.stringify({id:crypto.randomUUID()}),{flag:"wx"});
  if (!lstatSync(marker).isFile()) throw Error("Invalid item storage marker");
  z.object({id:z.string().uuid()}).parse(JSON.parse(readFileSync(marker,"utf8")));
  return {
    families,storage,client,ownershipTag:"Podible Items",
    retirement:transmissionRetirementDaemon(client.id,transmission),
    discover,
    metainfo:part => indexer.fetch(part),
    recent:indexer.recent && (family=>indexer.recent!(family)),
    publish:(version,rows) => publisher.publish(version,rows),
    submitted:(version,items) => publisher.submitted(version,items),
    verify:(version,rows) => publisher.verify(version,rows),
    retract:(version,items) => publisher.retract(version,items),
  };
}
