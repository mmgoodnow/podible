import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { corpusSource } from "../../scripts/export-prod-corpus-case";
import { fixRecoveredFingerprints } from "../../scripts/fix-recovered-transcript-fingerprints";
import { migrateManifestationTranscripts } from "../../scripts/migrate-manifestation-transcripts";
import { recoverAndFixTranscripts } from "../../scripts/recover-and-fix-transcripts";
import { fingerprintReader } from "../../scripts/transcript-storage";

function fixture(shared: boolean) {
  const dir = mkdtempSync(join(tmpdir(), "podible-transcript-"));
  const filename = join(dir, "backup.sqlite");
  const db = new Database(filename);
  const editions = shared ? "manifestation_keys" : "manifestations";
  db.exec(`
    CREATE TABLE books(id, title, author);
    INSERT INTO books VALUES (1, 'Fixture', 'Author');
    CREATE TABLE ${editions}(id, book_id, kind, duration_ms);
    INSERT INTO ${editions} VALUES (2, 1, 'ebook', NULL), (3, 1, 'audio', 600);
    CREATE TABLE assets(id, manifestation_id, sequence_in_manifestation, kind, mime, duration_ms);
    INSERT INTO assets VALUES (10, 2, 0, 'single', 'application/epub+zip', NULL),
      (11, 3, 1, 'single', 'audio/mp4', 300), (12, 3, 0, 'multi', 'audio/mp4', NULL);
    CREATE TABLE chapter_analysis(manifestation_id, status, chapters_json, algorithm_version, fingerprint);
    INSERT INTO chapter_analysis VALUES (3, 'succeeded', NULL, 'fixture', 'old');
    CREATE TABLE manifestation_transcripts(manifestation_id INTEGER PRIMARY KEY, status, source,
      algorithm_version, fingerprint, transcript_path, error, updated_at);
    CREATE TABLE asset_files(id, asset_id, path, source_path, size, start, end, duration_ms, title, updated_at);
  `);
  const files = [[1, 10, 0, 0], [2, 12, 100, 200], [3, 12, 0, 100], [4, 11, 0, 300]] as const;
  for (const [id, asset, start, duration] of files) {
    const file = join(dir, String(id));
    writeFileSync(file, "x".repeat(id));
    db.query("INSERT INTO asset_files VALUES (?, ?, ?, 'source', ?, ?, ?, ?, 'part', 'now')")
      .run(id, asset, file, id, start, start + duration, duration);
  }
  if (shared) db.exec(`
    CREATE TABLE lifecycle_files AS SELECT 'inv:' || id AS id, path, size AS size_bytes FROM asset_files;
    CREATE TABLE asset_file_keys AS SELECT id, asset_id, source_path, start, end, duration_ms, title,
      updated_at, CASE WHEN id=3 THEN 'original' END AS identity_path, 'inv:' || id AS inventory_id
      FROM asset_files;
    DROP TABLE asset_files;
  `);
  for (const id of [11, 12]) {
    writeFileSync(join(dir, id + "-old.json"), JSON.stringify({
      text: String(id), words: [{ startMs: 5, endMs: 10 }],
    }));
  }
  return {
    db, dir,
    transcript: () => db.query<{ transcript_path: string; fingerprint: string; status: string }, []>(
      "SELECT * FROM manifestation_transcripts WHERE manifestation_id=3"
    ).get(),
    // Execute stdin locally, with no SSH, ffprobe or inherited application configuration.
    corpus: (id: number | null) => JSON.parse(execFileSync(process.execPath, ["-"], {
      input: corpusSource(filename, id), cwd: dir, env: { PATH: dir }, encoding: "utf8",
    })),
    [Symbol.dispose]() {
      db.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

for (const shared of [false, true]) {
  test(`transcript and corpus scripts: ${shared ? "shared without views" : "legacy without identity_path"}`, async () => {
    using data = fixture(shared);
    const { db, dir, transcript, corpus } = data;
    await migrateManifestationTranscripts(db, dir);
    const combined = await Bun.file(transcript()!.transcript_path).json();
    expect(combined.text).toBe("12\n\n11");
    expect(combined.words[1].startMs).toBe(305);

    const part = async (assetId: number, durationMs: number | null, ids: number[]) => {
      const files = await Promise.all(ids.map(async size => {
        const file = join(dir, String(size));
        return { path: shared && size === 3 ? "original" : file, size, mtimeMs: (await Bun.file(file).stat()).mtimeMs };
      }));
      return assetId + ":" + createHash("sha256").update(JSON.stringify({
        version: "2026-04-22-atempo-2x-v1", kind: "transcript", model: "whisper-1", assetId, durationMs, files,
      })).digest("hex");
    };
    const expected = createHash("sha1").update(
      await part(12, null, [3, 2]) + "|" + await part(11, 300, [4])
    ).digest("hex");
    await fixRecoveredFingerprints(db, dir);
    expect(transcript()!.fingerprint).toBe(expected);
    expect(db.query("SELECT fingerprint FROM chapter_analysis").get()).toEqual({ fingerprint: expected });

    db.exec("UPDATE manifestation_transcripts SET status='failed', fingerprint='old'");
    await recoverAndFixTranscripts(db, dir);
    expect(transcript()).toMatchObject({ status: "succeeded", fingerprint: expected });
    expect(corpus(null)).toMatchObject([{ ebook_path: join(dir, "1"), audio_asset_id: 12 }]);
    const result = corpus(3);
    expect(result.assetFiles).toMatchObject([
      { id: 3, path: join(dir, "3"), size: 3, source_path: "source", start: 0, end: 100, duration_ms: 100, title: "part" },
      { id: 2, size: 2 }, { id: 4, size: 4 },
    ]);
    expect(result.ebookBase64).toBe("eA==");
    expect(JSON.parse(Buffer.from(result.transcriptBase64, "base64").toString())).toEqual(combined);
  });
}

test("incomplete shared inventory cannot produce a shortened transcript", async () => {
  using data = fixture(true);
  data.db.exec("DELETE FROM lifecycle_files WHERE id='inv:3'");
  await expect(migrateManifestationTranscripts(data.db, data.dir)).rejects.toThrow("Missing lifecycle inventory");
  expect(data.transcript()).toBeNull();
});

test("an interrupted transcript insert resumes only with identical content", async () => {
  using data = fixture(true);
  const { db, dir, transcript } = data;
  db.exec("CREATE TRIGGER fail BEFORE INSERT ON manifestation_transcripts BEGIN SELECT RAISE(ABORT, 'blocked'); END");
  await expect(migrateManifestationTranscripts(db, dir)).rejects.toThrow("blocked");
  expect(transcript()).toBeNull();
  db.exec("DROP TRIGGER fail");
  await migrateManifestationTranscripts(db, dir);
  const file = transcript()!.transcript_path;
  expect((await Bun.file(file).json()).text).toBe("12\n\n11");
  db.exec("DELETE FROM manifestation_transcripts");
  writeFileSync(file, "unrelated");
  await expect(migrateManifestationTranscripts(db, dir)).rejects.toThrow("EEXIST");
  expect(transcript()).toBeNull();
  expect(await Bun.file(file).text()).toBe("unrelated");
});

test("repair never replaces an existing destination", async () => {
  using data = fixture(true);
  const { db, dir, transcript } = data;
  await migrateManifestationTranscripts(db, dir);
  const before = transcript()!;
  const destination = join(dir, `m3-${await fingerprintReader(db)(3)}.json`);
  writeFileSync(destination, "unrelated");
  await expect(fixRecoveredFingerprints(db, dir)).rejects.toThrow("EEXIST");
  expect(transcript()).toEqual(before);
  expect(await Bun.file(destination).text()).toBe("unrelated");
  expect(await Bun.file(before.transcript_path).exists()).toBe(true);
});

test("neither repair treats live content-hashed artifacts as recovered files", async () => {
  using data = fixture(true);
  const { db, dir, transcript } = data;
  const file = join(dir, `m3-${"a".repeat(40)}-${"b".repeat(64)}.json`);
  writeFileSync(file, "{}");
  await recoverAndFixTranscripts(db, dir);
  expect(transcript()).toBeNull();
  db.query(`INSERT INTO manifestation_transcripts(manifestation_id, status, fingerprint, transcript_path)
            VALUES (3, 'succeeded', 'original', ?)`).run(file);
  await fixRecoveredFingerprints(db, dir);
  expect(transcript()).toMatchObject({ transcript_path: file, fingerprint: "original" });
  expect(await Bun.file(file).exists()).toBe(true);
});

test("a failed repair leaves the original artifact and database intact", async () => {
  using data = fixture(true);
  const { db, dir, transcript } = data;
  await migrateManifestationTranscripts(db, dir);
  const before = transcript()!;
  db.exec("CREATE TRIGGER fail BEFORE UPDATE ON chapter_analysis BEGIN SELECT RAISE(ABORT, 'blocked'); END");
  await expect(fixRecoveredFingerprints(db, dir)).rejects.toThrow("blocked");
  expect(transcript()).toEqual(before);
  expect(await Bun.file(before.transcript_path).exists()).toBe(true);
  db.exec("DROP TRIGGER fail");
  await fixRecoveredFingerprints(db, dir);
  expect(transcript()!.fingerprint).not.toBe(before.fingerprint);
});
