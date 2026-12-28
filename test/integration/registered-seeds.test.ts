import { expect, setSystemTime, spyOn, test } from "bun:test";
import { rename } from "node:fs/promises";
import { worker } from "../architecture/lifecycle-probes";
import { fixture } from "../fixtures/pressure";
import { seedLibrary, seedPorts, mirror } from "../fixtures/seed-library";

test("a persisted reuse request waits for its own storage root without fetching or adding", async () => {
  await using f = await fixture();
  const app = await seedLibrary(f);
  const command = app.input(mirror);
  await app.submit(command);
  const before = app.receipt(command);
  const count = app.count("file-list");
  const root = f.settings.movies.managedRoot;
  await rename(root,root+".offline");
  try {
    await expect(worker(f.root,"no-client")).rejects.toThrow("ENOENT");
  } finally {
    await rename(root+".offline",root);
  }
  expect(app.owner(command)).toMatchObject({status:"ready",failures:1});
  expect(app.count("client-open")).toBe(0);
  expect(app.count("file-list")).toBe(count);
  expect(app.subjects("linked-add")).toEqual([]);
  expect(app.receipt(command)).toEqual(before);
  expect(f.repo.crossSeed.optimisticRegistration(command.operationId)).toBeNull();
  await app.run("next-search");
  expect(app.receipt(command).outcome?.kind).toBe("seeding");
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  await app.assertPlayback();
},30_000);

test("a replacement client cannot claim a lost seed add before its original client returns", async () => {
  await using f = await fixture();
  const app = await seedLibrary(f);
  const command = app.input(mirror);
  const {operationId} = command;
  await app.submit(command);
  await app.run("crash-linked-add");
  const pending = f.repo.crossSeed.optimisticRegistration(operationId)!;
  const paused = await app.daemon(mirror);
  expect(paused.ref).toEqual(pending.ref);
  expect(paused.started).toBeFalsy();
  expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);

  using ports = seedPorts(f);
  using inspect = spyOn(ports.client,"inspect");
  const clientId = ports.client.id;
  expect(clientId).toBe(pending.ref.clientId);
  try {
    Object.assign(ports.client,{id:"transmission:"+crypto.randomUUID()});
    await expect(ports.tick()).rejects.toThrow("Changed seed binding");
    expect(inspect).not.toHaveBeenCalled();
    expect(f.repo.crossSeed.optimisticRegistration(operationId)).toEqual(pending);
    expect(f.repo.crossSeed.ownsOptimisticRegistration(operationId)).toBe(true);
    expect(await app.daemon(mirror)).toEqual(paused);
    expect(app.subjects("seed-start")).toEqual([]);
    Object.assign(ports.client,{id:clientId});
    setSystemTime(app.owner(command).due_ms+1);
    expect(await ports.tick()).toBe(true);
  } finally {
    setSystemTime();
  }
  expect(app.owner(command).status).toBe("done");
  expect(app.receipt(command).outcome).toMatchObject({kind:"seeding",torrentId:pending.torrentId});
  expect(app.subjects("linked-add")).toEqual([app.hash(mirror)]);
  expect(app.subjects("seed-start")).toEqual([app.hash(mirror)]);
  expect(f.repo.crossSeed.registrationOwner(pending.ref)).toBe(operationId);
  await app.assertPlayback();
},30_000);
