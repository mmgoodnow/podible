import { expect, test } from "bun:test";
import { observeSeedRecords, seedReader } from "../../src/media/retention-seeds";

const id = "a".repeat(40), directory = "/downloads/example";
const file = { name: "feature.mkv", length: 42, bytesCompleted: 42 };
function reader(torrents: unknown[]) {
  return seedReader({ clientId: "transmission:" + crypto.randomUUID(), rpc: {
    async call(method, args) {
      expect(method).toBe("torrent-get");
      expect(args).toMatchObject({ ids: [id] });
      return { torrents };
    }
  } });
}

test.each(["Podible Movies","Podible TV"] as const)("only one complete and owned seed is admissible for %s", async label => {
  const row = { hashString: id.toUpperCase(), downloadDir: directory, labels: [label],
    leftUntilDone: 0, secondsSeeding: 1200, status: 6, error: 0, files: [file] };
  const lookup = await observeSeedRecords(reader([row]), [id,id]);
  expect(lookup(id,directory,label).secondsSeeding).toBe(1200);
  for (const change of [{ files: [file,file] }, { files: [{ ...file, bytesCompleted: 0 }] },
    { error: 1 }, { status: 4 }, { leftUntilDone: 1 }, { downloadDir: "/elsewhere" },
    { hashString: "b".repeat(40) }, { labels: ["unmanaged"] }]) {
    const check = await observeSeedRecords(reader([{ ...row, ...change }]), [id]);
    expect(() => check(id,directory,label)).toThrow("not verified");
  }
  await expect(observeSeedRecords(reader([row,row]), [id])).rejects.toThrow();
});

test("no implicit all-torrents query or unbounded wait on missing proof", async () => {
  let calls = 0;
  const stalled = { ...reader([]), rpc: { call: () => { calls++; return new Promise<never>(() => {}); } } };
  await expect(observeSeedRecords(stalled,[])).rejects.toThrow("Invalid");
  await expect(observeSeedRecords(stalled,[id],0)).rejects.toThrow("Invalid");
  expect(calls).toBe(0);
  await expect(observeSeedRecords(stalled,[id],performance.now()+20)).rejects.toThrow("deadline");
  expect(calls).toBe(1);
});
