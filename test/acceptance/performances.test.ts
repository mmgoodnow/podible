import { expect, test } from "bun:test";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { fixture, matching, query } from "../fixtures/audio-editions";
import { addressFor, drainDeliveries } from "../fixtures/notifications";

test("two languages and performances stay independently playable without substituting the narrator", async () => {
  const copies = ["English Read by Jane Reader", "Spanish Read by Jane Reader", "English Read by Paul Smith",
    "Spanish GraphicAudio"].map(label => query+" "+label+" MP3");
  const f = await fixture(prompt => prompt.includes("**narrated**")
    ? matching(prompt,"narrated",[copies[0]!]) : matching(prompt,"dramatized",[copies[3]!]), {copies});
  try {
    const settings = f.repo.settings.ensureSettings();
    const to = addressFor(f.reader);
    settings.notifications.delivery = "live";
    Object.assign(settings.notifications.email, {
      host:"smtp.example.test", from:"podible@example.test", recipients:f.reader.id+"="+to,
    });
    f.repo.settings.updateSettings(settings);
    const reading = {...f.params,edition:"narrated" as const,language:"en",narrator:"Jane Reader"};
    const drama = {...f.params,edition:"dramatized" as const,language:"es"};
    const request = (input:typeof reading | typeof drama) => f.caller.book.requestAudioEdition(input);
    const [first,second] = await Promise.all([request(reading), request(drama)]);
    expect(first.jobId).not.toBe(second.jobId);
    for (const index of [0,3]) {
      await f.until(() => f.torrentClient.records.has(infoHashFromTorrentBytes(f.torrents["copy"+index]!)));
      await f.complete("copy"+index);
      const spec = index === 0 ? reading : drama;
      const {edition,...params} = spec;
      await f.until(async () => (await f.caller.book.audioEditionRequests(params)).requests
        .some(entry => entry.edition === edition && entry.status === "ready"));
      const {emails} = await drainDeliveries(f.repo,1);
      expect(emails.map(email => email.to)).toEqual([[to]]);
      if (index === 3) expect(emails[0]?.subject).toContain("GraphicAudio");
    }
    for (const input of [reading,drama]) {
      const result = await request(input);
      expect(result.status).toBe("ready");
      expect(f.repo.assets.getManifestation(result.manifestationId!)?.language).toBe(input.language);
      expect((await f.playback()).audioOptions.some(row => row.manifestationId === result.manifestationId)).toBe(true);
    }
    expect(f.torrentClient.adds).toHaveLength(2);
    await drainDeliveries(f.repo,0);
    expect(f.prompts.join(" ")).not.toContain(copies[1]!);
    expect(f.prompts.join(" ")).not.toContain(copies[2]!);
    expect(f.db.query(`SELECT count(DISTINCT p.item_id),count(DISTINCT p.version_id) FROM lifecycle_publications p
      JOIN lifecycle_demands d USING(item_id) JOIN lifecycle_items i ON i.id=p.item_id
      WHERE p.status='active' AND i.policy_key<>'default' AND d.withdrawn_at IS NULL`).values()).toEqual([[2,2]]);
  } finally { await f.close(); }
}, 20000);
