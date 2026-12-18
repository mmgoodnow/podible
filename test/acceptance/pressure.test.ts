import { expect,test } from "bun:test";
import { link,unlink } from "node:fs/promises";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { addEdition,fixture } from "../fixtures/pressure";

test("pressure compares a book and a watched movie without dropping requests or seed files",async()=>{
  await using f = await fixture();
  const movie = await f.add(1,4,100);
  const {item,book,file,link:reader} = await addEdition(f);
  const run = async()=>{
    const job = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
    await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
    expect(f.repo.getJob(job.id)?.status).toBe("succeeded");
  };
  const observe = f.adapters.observeDisk!;
  f.adapters.observeDisk = async root=>({...await observe(root),state:"unknown",availableBytes:null});
  await run();
  expect(await Bun.file(file).exists()).toBe(true);
  expect(await Bun.file(movie.canonical).exists()).toBe(true);
  f.adapters.observeDisk = observe;
  await run();
  expect(await Bun.file(file).exists()).toBe(false);
  expect(await Bun.file(reader).exists()).toBe(false);
  expect(await Bun.file(movie.canonical).exists()).toBe(true);
  expect(await Bun.file(movie.seed).exists()).toBe(true);
  const key = {namespace:"item",id:item};
  expect(f.repo.retention.get(key)?.desiredPresence).toBe("evicted");
  expect(f.repo.catalog.claims({id:book.id,addedAt:book.added_at})).toHaveLength(1);
  f.repo.catalog.recordRequest(book.id,f.user.id);
  expect(f.repo.retention.get(key)?.desiredPresence).toBe("present");
  expect(f.repo.retention.journal.selection(item)).toBeNull();
});

test("book grace, shared links and active work prevent cleanup",async()=>{
  await using f = await fixture();
  const {item,book,file} = await addEdition(f);
  const run = async()=>{
    const job = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
    await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
    expect(f.repo.getJob(job.id)?.status).toBe("succeeded");
    expect(f.repo.retention.journal.selection(item)).not.toBeNull();
    expect(await Bun.file(file).exists()).toBe(true);
  };
  const later = f.adapters.now;
  f.adapters.now = Date.now;
  await run();
  f.adapters.now = later;
  await link(file,file+".shared");
  await run();
  await unlink(file+".shared");
  const job = f.repo.createJob({type:"retention_cleanup",maxAttempts:1});
  const observe = f.adapters.observeDisk!;
  let started = false;
  f.adapters.observeDisk = async root=>{
    if (!started) {
      f.repo.createJob({type:"acquire",bookId:book.id,payload:{bookId:book.id,media:["ebook"]}});
      started = true;
    }
    return observe(root);
  };
  await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
  expect(started).toBe(true);
  expect(f.repo.getJob(job.id)?.status).toBe("succeeded");
  expect(await Bun.file(file).exists()).toBe(true);
});
