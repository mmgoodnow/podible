import { join } from "node:path";
import { lstatSync, mkdirSync, readFileSync, readdirSync, realpathSync, writeFileSync } from "node:fs";
import { z } from "zod";
import { linkedFamilies, validateFamilies, type FamilyRegistration } from "../media/formats";
import { selection } from "@podible/application/item-command";
import type { CatalogDisplay, ItemServices } from "../media/item-family";
import { transmissionRetirementDaemon } from "../media/torrent-retirement-transmission";
import { lifecycleCatalogs } from "./lifecycle-catalog";
import type { Registration } from "@podible/engine/values/family";

// Do not accept a structural look-alike at either dispatch boundary. These
// sets establish provenance only; no services can be retrieved from them.
const catalogHosts = new WeakSet<object>();
const workerHosts = new WeakSet<object>();
const standalone = new WeakSet<object>([linkedFamilies.descriptors]);

export function requireCatalogHost(host: object | undefined) {
  if (host !== undefined && !catalogHosts.has(host)) throw Error("Unregistered catalog host");
}

export function requireWorkerHost(host: ItemServices | undefined) {
  if (host === undefined) return;
  if (!workerHosts.has(host) || host.retirement.clientId !== host.client.id)
    throw Error("Unregistered or mismatched worker host");
}

export function workerRegistrations(host: {
  registrations?: readonly FamilyRegistration[];
  itemServices?: ItemServices;
}): readonly FamilyRegistration[] {
  requireWorkerHost(host.itemServices);
  const registrations = host.registrations ?? host.itemServices?.registrations ?? linkedFamilies.descriptors;
  if (host.itemServices ? host.itemServices.registrations !== registrations : !standalone.has(registrations))
    throw Error("Unregistered or mismatched worker registrations");
  return registrations;
}

export function bindCatalogs(linked: typeof linkedFamilies, readers: readonly Registration[] = []) {
  const registrations: readonly FamilyRegistration[] = validateFamilies(linked);
  const {clients} = linked;
  const families = Object.freeze(clients?.indexer.families.map(name => {
    const provider = linked.evidence.get(name);
    if (!provider) throw Error("Missing catalog binding");
    return provider;
  }) ?? []);
  const displays = Object.freeze(families.map(({family, sources}): CatalogDisplay => Object.freeze({
    family,
    display(workId: string, itemId: string) {
      const row = sources.display(workId, itemId);
      return row && { title: row.title, itemTitle: row.itemTitle, position: row.position };
    },
  })));
  const discover:ItemServices["discover"] = async scope => {
    if (!clients) throw Error("Missing catalog clients");
    return selection.array().parse(await clients.indexer.search(scope));
  };
  const catalog = readers.length ? { lifecycle: lifecycleCatalogs(readers) } : {};
  const host = Object.freeze({...catalog, registrations, families, displays, discover,
    client: clients && {id:clients.client.id}, storage: clients && itemStorage(clients.root)});
  catalogHosts.add(host);
  return host;
}

export function itemStorage(root:string) {
  const base = realpathSync(root);
  return {contentRoot:join(base,"item-content"),downloadRoot:join(base,"downloads")};
}

export function bindWorkerFamilies(linked: typeof linkedFamilies) {
  const {registrations, families, displays, discover, storage} = bindCatalogs(linked);
  if (!linked.clients || !storage) {
    standalone.add(registrations);
    return {registrations, itemServices: undefined};
  }
  const {client,transmission,indexer,publisher} = linked.clients;
  const marker = join(storage.contentRoot,".podible-content.json");
  mkdirSync(storage.contentRoot,{recursive:true});
  if (realpathSync(storage.contentRoot) !== storage.contentRoot) throw Error("Redirected item storage");
  if (!readdirSync(storage.contentRoot).length)
    writeFileSync(marker,JSON.stringify({id:crypto.randomUUID()}),{flag:"wx"});
  if (!lstatSync(marker).isFile()) throw Error("Invalid item storage marker");
  z.object({id:z.string().uuid()}).parse(JSON.parse(readFileSync(marker,"utf8")));
  const itemServices: ItemServices = {
    registrations,families,displays,storage,client,ownershipTag:"Podible Items",
    retirement:transmissionRetirementDaemon(client.id,transmission),
    discover,
    metainfo:part => indexer.fetch(part),
    recent:family=>indexer.recent(family),
    publish:(version,rows) => publisher.publish(version,rows),
    submitted:(version,items) => publisher.submitted(version,items),
    verify:(version,rows) => publisher.verify(version,rows),
    retract:(version,items) => publisher.retract(version,items),
  };
  for (const name of ["registrations", "families"])
    Object.defineProperty(itemServices, name, { writable: false, configurable: false });
  workerHosts.add(itemServices);
  catalogHosts.add(itemServices);
  return {registrations, itemServices};
}
