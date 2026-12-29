import { expect, test } from "bun:test";
import { existsSync, lstatSync, statSync, promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { randomUUID } from "node:crypto";
import { initializeManagedContent } from "../../src/media/library-view";
import { adoptContentFile } from "../../src/media/content-store";

import {
  adoptManagedObject, managedReceiptPath, readManagedObject, refreshManagedReceipt,
  renameNoReplace, resolveManagedSource,
} from "../../src/media/managed-object";

test("adoption preserves a read-only seed view and refuses replacement bytes", async () => {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-content-")),
  );
  const contentRoot = `${root}/objects`;
  const sourceRoot = `${root}/downloads`;
  await initializeManagedContent(contentRoot);
  await fs.mkdir(sourceRoot);
  const sourcePath = `${sourceRoot}/movie.mkv`;
  await fs.writeFile(sourcePath, "verified movie");
  const input = {
    contentRoot,
    sourceRoot,
    sourcePath,
    fileId: randomUUID(),
    expectedSize: 14,
  };
  try {
    const file = await adoptContentFile(input);
    expect(await adoptContentFile(input)).toEqual(file);
    const stored = path.join(contentRoot, file.relativePath);
    expect(await fs.readlink(sourcePath)).toBe(stored);
    expect((await fs.lstat(stored)).nlink).toBe(1);
    expect((await fs.stat(stored)).mode & 0o222).toBe(0);
    await fs.unlink(sourcePath);
    await fs.writeFile(sourcePath, "changed movie!");
    expect(await fs.readFile(stored, "utf8")).toBe("verified movie");
    await expect(adoptContentFile(input)).rejects.toThrow("Missing managed source projection");
    expect(await fs.readFile(stored, "utf8")).toBe("verified movie");
    const alias = `${sourceRoot}/alias.mkv`;
    await fs.symlink(sourcePath, alias);
    await expect(
      adoptContentFile({ ...input, sourcePath: alias, fileId: randomUUID() }),
    ).rejects.toThrow("escaped");
    await expect(
      adoptContentFile({ ...input, expectedSize: 1, fileId: randomUUID() }),
    ).rejects.toThrow("size differs");
    expect(
      (await fs.readdir(path.dirname(stored))).filter((name) =>
        name.startsWith(".podible-copy-"),
      ),
    ).toEqual([]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("cancelled adoption does not publish partial bytes or mutate the source", async () => {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-content-cancel-")),
  );
  try {
    await initializeManagedContent(`${root}/objects`);
    await fs.mkdir(`${root}/downloads`);
    await fs.writeFile(
      `${root}/downloads/movie.mp4`,
      Buffer.alloc(2 * 1024 ** 2, 42),
    );
    const id = randomUUID();
    let calls = 0;
    await expect(
      adoptContentFile({
        contentRoot: `${root}/objects`,
        sourceRoot: `${root}/downloads`,
        sourcePath: `${root}/downloads/movie.mp4`,
        fileId: id,
        expectedSize: 2 * 1024 ** 2,
        assertActive() {
          if (++calls >= 3) throw new Error("cancelled");
        },
      }),
    ).rejects.toThrow("cancelled");
    expect(await fs.readdir(`${root}/objects/files/${id.slice(0, 2)}`)).toEqual(
      [],
    );
    expect((await fs.stat(`${root}/downloads/movie.mp4`)).size).toBe(
      2 * 1024 ** 2,
    );
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

async function managedFixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "media-safety-")));
  const contentRoot = path.join(root,"objects");
  await initializeManagedContent(contentRoot);
  await fs.mkdir(path.join(root,"downloads"));
  const source = path.join(root,"downloads","movie.mkv");
  await fs.writeFile(source,"verified movie");
  const id = "a".repeat(64), relativePath = id+".mkv";
  const object = path.join(contentRoot,relativePath);
  const input = { contentRoot, source, id, relativePath, sizeBytes:14 };
  return { input, root, source, object, contentRoot,
    async [Symbol.asyncDispose]() { await fs.rm(root,{recursive:true,force:true}); } };
}

for (const after of [false,true]) test("a crash "+(after?"after":"before")+" exchange preserves the daemon path and needs its exact claim",async () => {
  await using f = await managedFixture();
  const journal = managedReceiptPath(f.object)+".pending";
  const original = await fs.stat(f.source);
  await expect(adoptManagedObject({...f.input,check() {
    if (existsSync(journal) && lstatSync(f.source).isSymbolicLink()===after) throw Error("interrupted");
  }})).rejects.toThrow("interrupted");
  expect(await fs.readFile(f.source,"utf8")).toBe("verified movie");
  expect(readManagedObject(f.contentRoot,f.object)).toBeNull();
  if (after) {
    expect(()=>resolveManagedSource(f.contentRoot,f.source)).toThrow();
    expect(resolveManagedSource(f.contentRoot,f.source,true)).toBe(f.object);
  }
  expect(await adoptManagedObject(f.input)).toBe(f.object);
  expect((await fs.stat(f.object)).ino).toBe(original.ino);
  expect(await fs.readlink(f.source)).toBe(f.object);
  expect(existsSync(journal)).toBe(false);
  const proof = readManagedObject(f.contentRoot,f.object)!;
  expect(proof.presence).toBe("present");
  expect(()=>readManagedObject(f.contentRoot,f.object,{contentOwner:randomUUID()})).toThrow("ownership");
  await fs.unlink(f.source);
  expect(readManagedObject(f.contentRoot,f.object)).toEqual(proof);
  await fs.unlink(f.object);
  expect(readManagedObject(f.contentRoot,f.object)).toEqual({...proof,presence:"missing"});
});

test("a lost or substituted claim cannot grant write access or authorize a different inode",async () => {
  await using f = await managedFixture();
  const journal = managedReceiptPath(f.object)+".pending";
  await expect(adoptManagedObject({...f.input,check() {
    if (existsSync(journal)) throw Error("interrupted");
  }})).rejects.toThrow("interrupted");
  await fs.rename(f.source,f.source+".old");
  await fs.writeFile(f.source,"verified movie");
  await expect(adoptManagedObject(f.input)).rejects.toThrow("identity changed");
  expect((await fs.lstat(f.source)).isFile()).toBe(true);
  expect(await fs.readFile(f.source+".old","utf8")).toBe("verified movie");
  expect(existsSync(f.object)).toBe(false);
});

test("a second writable alias or an unclaimed destination cannot be adopted",async () => {
  await using f = await managedFixture();
  await fs.link(f.source,f.source+".alias");
  await expect(adoptManagedObject(f.input)).rejects.toThrow("unique file");
  await fs.unlink(f.source+".alias");
  await fs.symlink(f.object,f.object);
  await expect(adoptManagedObject(f.input)).rejects.toThrow("collision");
  expect((await fs.lstat(f.source)).isFile()).toBe(true);
  expect(await fs.readlink(f.object)).toBe(f.object);
});

test("a fenced rollback can refresh ctime only on the same immutable object",async () => {
  await using f = await managedFixture();
  await adoptManagedObject(f.input);
  const receipt = readManagedObject(f.contentRoot,f.object)!;
  const expected = {device:receipt.dev,inode:receipt.ino,mtimeNs:receipt.mtimeNs,
    ctimeNs:receipt.ctimeNs,sizeBytes:receipt.sizeBytes};
  const restore = () => refreshManagedReceipt(f.contentRoot,receipt.contentOwner,f.object,expected);
  const quarantine = f.object+".quarantine";
  await fs.writeFile(quarantine,"unrelated");
  expect(()=>renameNoReplace(f.object,quarantine)).toThrow();
  expect(await fs.readFile(quarantine,"utf8")).toBe("unrelated");
  await fs.unlink(quarantine);
  await Bun.sleep(5);
  renameNoReplace(f.object,quarantine);
  renameNoReplace(quarantine,f.object);
  expect(()=>readManagedObject(f.contentRoot,f.object)).toThrow("changed file");
  expect(()=>refreshManagedReceipt(f.contentRoot,receipt.contentOwner,f.object,{...expected,ctimeNs:"1"})).toThrow();
  restore();
  restore();
  expect(readManagedObject(f.contentRoot,f.object)?.presence).toBe("present");
  renameNoReplace(f.object,quarantine);
  await fs.writeFile(f.object,"verified movie",{mode:0o444});
  expect(restore).toThrow();
  expect(()=>readManagedObject(f.contentRoot,f.object)).toThrow();
});

test("foreign files stay independent, even when this filesystem cannot reflink",async () => {
  await using f = await managedFixture();
  const external=path.join(f.root,"manual.mkv");
  await fs.rename(f.source,external);
  const original=await fs.stat(external);
  await expect(adoptManagedObject({...f.input,source:external})).rejects.toThrow("escapes managed downloads");
  try {
    await adoptManagedObject({...f.input,source:external,external:true});
    expect((await fs.lstat(f.object)).ino).not.toBe(original.ino);
    expect(readManagedObject(f.contentRoot,f.object)?.kind).toBe("clone");
    await fs.writeFile(external,"changed movie!");
    expect(await fs.readFile(f.object,"utf8")).toBe("verified movie");
    await expect(adoptManagedObject({...f.input,source:external,external:true})).rejects.toThrow("changed");
  } catch (error) {
    expect(["ENOTSUP","EOPNOTSUPP","ENOSYS","EXDEV"]).toContain((error as NodeJS.ErrnoException).code ?? "");
    expect(await fs.readFile(external,"utf8")).toBe("verified movie");
    expect(existsSync(f.object)).toBe(false);
  }
  expect((await fs.lstat(external)).ino).toBe(original.ino);
  expect((await fs.lstat(external)).mode).toBe(original.mode);
});

test.skipIf(!existsSync("/dev/shm") || statSync("/dev/shm").dev===statSync(os.tmpdir()).dev)(
  "cross-device media moves fail without copying or displacing either file",async () => {
    await using f = await managedFixture();
    const other=await fs.mkdtemp("/dev/shm/podible-media-");
    try {
      const target=path.join(other,"media.mkv");
      expect(()=>renameNoReplace(f.source,target)).toThrow();
      expect(existsSync(target)).toBe(false);
      expect(await fs.readFile(f.source,"utf8")).toBe("verified movie");
      await fs.writeFile(target,"unrelated");
      await expect(adoptManagedObject({...f.input,source:target,sizeBytes:9,external:true})).rejects.toThrow();
      expect(await fs.readFile(target,"utf8")).toBe("unrelated");
      expect(existsSync(f.object)).toBe(false);
    } finally { await fs.rm(other,{recursive:true,force:true}); }
  });
