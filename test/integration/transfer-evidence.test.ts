import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { expect, spyOn, test } from "bun:test";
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
  const {ref,client} = f;
  const {snapshot} = client.records.get(ref.nativeId)!;
  snapshot.registrationDigest = "a".repeat(64);
  snapshot.state = "inactive";
  using add = spyOn(client,"ensureAdded");
  using resume = spyOn(client,"resume");
  f.lost();
  const authorized = await f.feed.reply();
  expect(authorized.effects[0]?.action.kind).toBe("resume-transfer");
  expect(f.feed.session().state.transfers[0]?.registration).toBe(snapshot.registrationDigest);
  snapshot.registrationDigest = "b".repeat(64);
  await expect(f.feed.reply()).rejects.toThrow("identity or destination mismatch");
  client.records.delete(ref.nativeId);
  await expect(f.feed.reply()).rejects.toThrow(TorrentNotFoundError);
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
