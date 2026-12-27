import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";

test("a rejected assignment preserves only the original reservation and cannot redirect its receipt", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const jobs = repo.itemJobs;
  const {acquisitionId} = jobs.request(1,"album",{workId:"disc",items:[{id:"track",format:"album-track",policyKey:"standard"}]});
  if (!acquisitionId) throw Error("Missing acquisition");
  const id = acquisitionId;
  const transfer = {id:"opaque",clientId:"fixture",nativeId:"record"};
  const part = {transfer,release:{id:"selected",provider:"fixture",externalId:"disc"}};
  const location = {rootId:"items",relativePath:"transfer-record"};
  repo.jobs.transaction(()=>jobs.reservePart(id,[part],0));
  const confirm = () => repo.jobs.transaction(()=>{
    const registration = jobs.registerDownload(part,location);
    jobs.confirmPart(id,part,0);
    return registration;
  });
  db.exec(`CREATE TEMP TRIGGER refuse_pair BEFORE INSERT ON lifecycle_source_pairs
    BEGIN SELECT RAISE(ABORT,'refused pair'); END`);
  expect(confirm).toThrow("refused pair");
  expect(db.query("SELECT id,registration_id,consumer_manifest FROM lifecycle_transfers").all())
    .toEqual([{id:transfer.id,registration_id:null,consumer_manifest:"[]"}]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_transfers").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_releases").all()).toEqual([]);
  db.exec("DROP TRIGGER refuse_pair");
  const registration = confirm();
  expect(confirm()).toBe(registration);
  expect(()=>repo.jobs.transaction(()=>jobs.confirmPart(id,{transfer,release:{...part.release,id:"different"}},0)))
    .toThrow("Transfer identity conflict");
  expect(()=>repo.transfers.reserve(transfer,location,"other",{ownership_tag:"different"})).toThrow("ownership");
  expect(repo.transfers.byId(registration)).toMatchObject({transfer_id:transfer.id,offer_key:part.release.id,ownership_tag:null});
  expect(db.query("SELECT * FROM lifecycle_source_pairs").values()).toEqual([[id,transfer.id,part.release.id]]);
});
