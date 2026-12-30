import { bindSampleReads, bindWatchReads } from "../../src/runtime/rpc/streams";
import { expect, test, setSystemTime, spyOn } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { canWatchTransfer,transferSamples } from "../../src/runtime/acquisition-transfer";
import { transferIntervalMs } from "../../src/runtime/acquisition-transfer-contracts";
import { DownloadReading } from "../../web/src/stage-tracker";
import { recording } from "../fixtures/three-volumes";

test("live multipart progress shares reads, distinguishes missing values and stops with the viewer",async()=>{
  using f=recording();
  await f.start();
  expect(f.repo.jobs.readBookActivity(f.book.id)).toMatchObject({activeAcquisition:true,activeDownload:true});
  const scope = {media:"book" as const,id:f.book.id};
  const authorization = bindWatchReads(f.repo.db,f.repo.jobs);
  const reads = bindSampleReads(f.repo.db,f.repo.jobs);
  const visible=()=>canWatchTransfer(authorization,f.reader.id,scope);
  expect(visible()).toBe(true);
  expect(canWatchTransfer(authorization,f.reader.id+1,scope)).toBe(false);
  const inspect=spyOn(f.client,"inspect");
  const controller=new AbortController();
  const stream=()=>transferSamples(reads,scope,visible,controller.signal,undefined,f.client,async()=>{
    setSystemTime(new Date(Date.now()+transferIntervalMs));
  });
  const first=stream(),second=stream();
  const snapshots=f.hashes.map(hash=>f.client.records.get(hash)!.snapshot);
  async function render(){
    const next=await first.next();
    if(next.done) throw new Error("Subscription ended early");
    return renderToStaticMarkup(createElement(DownloadReading,{sample:next.value.sample}));
  }
  try {
    snapshots[0]!.bytesDone=null;
    expect(await render()).not.toContain("%");
    expect((await second.next()).value).toEqual({sample:null});
    expect(inspect).toHaveBeenCalledTimes(3);
    await second.return(undefined);
    for(const s of snapshots) Object.assign(s,{bytesDone:50,sizeBytes:100,downloadBytesPerSecond:10});
    snapshots[0]!.downloadBytesPerSecond=null;
    const unknown=await render();
    expect(unknown).toContain("50%");
    expect(unknown).not.toContain("ETA");
    expect(unknown).not.toContain("B/s");
    snapshots[0]!.downloadBytesPerSecond=2;
    const measured=await render();
    expect(measured).toContain("ETA 25s");
    expect(measured).toContain("22 B/s");
    for(const s of snapshots) s.bytesDone=99;
    const estimated=await render();
    expect(estimated).toContain("--transfer-end:99.9%");
    expect(estimated).not.toContain("100%");
    controller.abort();
    expect((await first.next()).done).toBe(true);
    expect(inspect).toHaveBeenCalledTimes(12);
  } finally {
    inspect.mockRestore();
    setSystemTime();
  }
});
