import { expect, spyOn, test } from "bun:test";
import { downloadObservation } from "../../src/media/download-observation";
import { settleRegistration } from "../../src/media/torrent-use";
import { forRegistration } from "../fixtures/inputs";
import { threeVolumes } from "../fixtures/three-volumes";
import { transferAction } from "../fixtures/transfer-action";

test("a second listing cannot adopt a moved client registration", async () => {
  await using current = await transferAction();
  await using alternative = await transferAction(current);
  const observed = await current.send();
  expect(observed.result).toMatchObject({kind:"transfer",value:{state:"stopped"}});
  expect(current.client.resumes).toEqual([]);
  const {snapshot} = current.client.records.get(current.ref.nativeId)!;
  snapshot.location = {...snapshot.location,relativePath:"moved"};
  using add = spyOn(current.client,"ensureAdded");
  // The listing has a separate reservation but resolves to this client's existing hash.
  expect(alternative.add.release).not.toBe(current.add.release);
  expect(alternative.ref.nativeId).toBe(current.ref.nativeId);
  await expect(alternative.send()).rejects.toThrow("Unexpected existing registration");
  current.lost();
  await expect(current.feed.reply()).rejects.toThrow("identity or destination mismatch");
  expect(current.feed.session().state.transfers).toEqual([]);
  expect(current.client.resumes).toEqual([]);
  expect(add).not.toHaveBeenCalled();
});

test("a recorded writer cannot be replaced between observation and resume or recreated on absence", async () => {
  await using f = await transferAction();
  await f.send();
  const {ref,location,client} = f;
  const {snapshot} = client.records.get(ref.nativeId)!;
  snapshot.registrationDigest = "a".repeat(64);
  snapshot.state = "inactive";
  using add = spyOn(client,"ensureAdded");
  using resume = spyOn(client,"resume");
  const observation = downloadObservation([{ref,location,client,assertActive() {}}]);
  const [seen] = await observation.read();
  expect(seen).toMatchObject({ref,location,registrationDigest:snapshot.registrationDigest});
  observation.record({...seen!},0);
  snapshot.registrationDigest = "b".repeat(64);
  await expect(observation.resume()).rejects.toThrow("Registration changed before resume");
  client.records.delete(ref.nativeId);
  expect(await observation.read()).toEqual([null]);
  expect(add).not.toHaveBeenCalled();
  expect(resume).not.toHaveBeenCalled();
});

test.each(["piece-mismatch","storage","completed-storage"] as const)(
  "reconciling a lost add refuses %s without resuming or accepting it", async fault => {
    await using f = await transferAction();
    f.client.failAddReplyOnce = true;
    await expect(f.send()).rejects.toThrow("Lost add acknowledgment");
    f.lost();
    const {snapshot} = f.client.records.get(f.ref.nativeId)!;
    if (fault === "piece-mismatch") snapshot.integrityError = fault;
    else snapshot.errorKind = "storage";
    if (fault === "completed-storage") Object.assign(snapshot,{complete:true,state:"seeding",bytesDone:3});
    using add = spyOn(f.client,"ensureAdded");
    await expect(f.feed.reply()).rejects.toThrow(fault === "piece-mismatch" ? "identity or destination mismatch" : "storage error");
    expect(f.feed.session().state.transfers).toEqual([]);
    expect(add).not.toHaveBeenCalled();
    expect(f.client.resumes).toEqual([]);
  });

test("replacing the original admission during a lost-reply read fences settlement", async () => {
  using f = threeVolumes();
  const {torrentBytes,infoHash} = f.parts[0]!;
  const key = {clientId:f.client.id,infoHash};
  f.repo.jobs.transaction(() => f.repo.registrations.admit(key,crypto.randomUUID()));
  f.client.failAddReplyOnce = true;
  await expect(f.client.ensureAdded({metainfo:torrentBytes,location:{rootId:"books",relativePath:infoHash}}))
    .rejects.toThrow("Lost add acknowledgment");
  f.reopen();
  const journal = f.repo.registrations;
  const old = journal.state(key).users[0]!;
  const inspect = f.client.inspect.bind(f.client);
  using read = spyOn(f.client,"inspect").mockImplementationOnce(async ref => {
    const row = await inspect(ref);
    f.repo.jobs.transaction(() => {
      journal.release(key,old.token);
      journal.admit(key,old.operationId);
    });
    return row;
  });
  let binds = 0;
  const settle = async () => {
    const {token,operationId} = journal.state(key).users[0]!;
    const seen = await f.client.inspect({clientId:f.client.id,nativeId:infoHash});
    return settleRegistration(forRegistration(f.repo),key,seen.ref,{token,operationId,bind() {
      expect(f.db.inTransaction).toBe(true);
      journal.assertWritable(key,token);
      return ++binds;
    }});
  };
  await expect(settle()).rejects.toThrow("no valid producer admission");
  expect(binds).toBe(0);
  expect(journal.state(key).users).toHaveLength(1);
  expect(await settle()).toBe("bound");
  expect(binds).toBe(1);
  expect(journal.state(key).users).toEqual([]);
  expect(f.client.adds).toEqual([infoHash]);
});
