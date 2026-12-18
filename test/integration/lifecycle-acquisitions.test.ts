import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { convertLifecycle } from "../fixtures/cutover/convert";

const start = "2026-01-01T00:00:00.000Z";
const end = "2026-01-02T00:00:00.000Z";

function convert(fixture: string) {
  const db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=ON");
  installPreCutoverSchema(db);
  db.exec(fixture);
  convertLifecycle(db);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  return db;
}

test("book attempts preserve distinct releases, format, and orphaned transfer history", () => {
  using db = convert(`
    INSERT INTO books(id,title,author,added_at,updated_at) VALUES(7,'Book','Writer','${start}','${end}');
    INSERT INTO releases(id,book_id,provider,provider_guid,title,media_type,info_hash,url,snatched_at,status,updated_at)
    VALUES(1,7,'index','guid','A','audio','AA','a','${start}','imported','${end}'),
          (2,7,'index','guid','B','ebook','bb','b','${start}','failed','${end}'),
          (3,7,'index',NULL,'C','audio','cc','c','${start}','downloaded','${end}');
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
    VALUES(4,'client','aa','{}',''),(5,'old','cc','{}','');
    INSERT INTO book_torrent_bindings(torrent_id,book_id,release_id,created_at)
    VALUES(4,7,1,'${start}'),(5,7,NULL,'${start}');
    INSERT INTO manifestations(id,book_id,kind,total_size,created_at,updated_at)
    VALUES(1,7,'audio',10,'${start}','${end}');
    INSERT INTO assets(id,book_id,kind,mime,total_size,source_release_id,manifestation_id,created_at,updated_at)
    VALUES(8,7,'single','audio/mpeg',10,1,1,'${start}','${end}');
    INSERT INTO asset_files(id,asset_id,path,size,start,end,duration_ms,updated_at)
    VALUES(9,8,'audio.mp3',10,0,9,100,'${end}');
  `);
  expect(db.query("SELECT id,status,created_at,finished_at FROM lifecycle_acquisitions ORDER BY id").all())
    .toEqual([
      { id: "book:1", status: "finished", created_at: start, finished_at: end },
      { id: "book:2", status: "finished", created_at: start, finished_at: end },
      { id: "book:3", status: "open", created_at: start, finished_at: null },
    ]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_items ORDER BY acquisition_id").values())
    .toEqual([["book:1","audio:7",1],["book:2","ebook:7",1],["book:3","audio:7",1]]);
  expect(db.query("SELECT * FROM lifecycle_releases ORDER BY id").all()).toEqual([
    { id: "book:1", provider: "index", external_id: "guid" },
    { id: "book:2", provider: "index", external_id: "guid" },
    { id: "book:3", provider: "index", external_id: null },
  ]);
  const unclaimed = {registration_id:null,location_json:null,offer_key:null,observation_json:null,
    backend:null,root_path:null,root_token:null,ownership_tag:null,stewardship_binding_json:null,layout_json:null};
  expect(db.query("SELECT * FROM lifecycle_transfers ORDER BY id").all()).toEqual([
    {id:"torrent:4",client_id:"client",native_id:"aa",consumer_manifest:'["book:1"]',...unclaimed},
    {id:"torrent:5",client_id:"old",native_id:"cc",consumer_manifest:"[]",...unclaimed},
  ]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_transfers").values()).toEqual([["book:1","torrent:4"]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files").values()).toEqual([["torrent:4","asset:9"]]);
});

test("movie attempts share offers without assigning every attempted torrent to the imported file", () => {
  using db = convert(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,5,'{}','${start}');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(7,1,'p','{}','${start}');
    INSERT INTO jobs(id,type,created_at) VALUES(3,'movie_acquire','${start}'),(4,'movie_acquire','${start}');
    INSERT INTO job_executions(job_id,run_id) VALUES(3,'job:movie_acquire:3:0'),(4,'old');
    CREATE TABLE terminal_history(job_id INTEGER PRIMARY KEY,run_id TEXT,generation INTEGER,type TEXT,status TEXT,updated_at TEXT);
    INSERT INTO terminal_history(job_id,run_id,generation,type,status,updated_at)
    VALUES(4,'old',0,'movie_acquire','cancelled','${end}');
    INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
    VALUES('job:movie_acquire:3:0','movie_acquire','start','{}','cancelled',0,${Date.parse(end)});
    INSERT INTO movie_acquisitions(id,target_id,reason,created_at,finished_at,job_id)
    VALUES(1,7,'initial','${start}','${end}',NULL),(2,7,'upgrade','${start}',NULL,3),
          (3,7,'recovery','${start}',NULL,4);
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
    VALUES(1,'a','hash','{}','key'),(2,'b','hash','{}','key'),(3,'c','oth','{}','old');
    INSERT INTO movie_acquisition_downloads(acquisition_id,torrent_id) VALUES(1,1),(1,2),(1,3),(2,3);
    INSERT INTO movie_versions(id,movie_id,acquisition_id,facts_json,created_at) VALUES(9,1,1,'{}','${end}');
    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at) VALUES('f','path',10,'{}','${end}');
    INSERT INTO movie_version_files(version_id,file_id,sequence) VALUES(9,'f',0);
    INSERT INTO app_state(key,value_json,updated_at)
    VALUES('release-health:movie-version-source:9','{"id":2,"clientId":"b","nativeId":"hash","offerKey":"key"}','${end}');
  `);
  expect(db.query("SELECT id,acquisition_id FROM jobs ORDER BY id").values()).toEqual([[3,"movie:2"],[4,"movie:3"]]);
  expect(db.query("SELECT id,reason,status,finished_at FROM lifecycle_acquisitions ORDER BY id").values())
    .toEqual([["movie:1","initial","finished",end],["movie:2","upgrade","cancelled",end],
      ["movie:3","recovery","cancelled",end]]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_releases ORDER BY 1,2").values())
    .toEqual([["movie:1","offer:key"],["movie:1","offer:old"],["movie:2","offer:old"]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files").values()).toEqual([["torrent:2","managed:f"]]);
});

test("TV imports only scoped episodes and proven files, not request-wide or single-attempt guesses", () => {
  using db = convert(`
    INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
    VALUES(1,'local','1','user','${start}','${start}');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(1,'show','{}','${start}');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at)
    VALUES(1,'a','{}','${start}'),(2,'b','{}','${start}'),(3,'c','{}','${start}');
    INSERT INTO tv_entry_episodes(entry_id,episode_id) VALUES(1,1),(1,2),(1,3);
    INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(4,1,'p','{}','${start}');
    INSERT INTO tv_requests(id,user_id,target_id,request_key,created_at) VALUES(1,1,4,'request','${start}');
    INSERT INTO tv_request_episodes(request_id,entry_id,episode_id) VALUES(1,1,1),(1,1,2),(1,1,3);
    INSERT INTO tv_acquisitions(id,target_id,request_id,reason,decision_json,created_at)
    VALUES(1,4,1,'initial','{"batchEpisodeIds":[2,1]}','${start}'),
          (2,4,1,'recovery',NULL,'${start}'),(3,4,1,'initial',NULL,'${start}');
    INSERT INTO media_torrents(id,client_id,native_id,location_json,offer_key)
    VALUES(1,'a','hash','{}','key'),(2,'b','hash','{}','key'),(3,'b','seed','{}','copy');
    INSERT INTO tv_acquisition_downloads(acquisition_id,torrent_id) VALUES(1,1),(1,2),(2,1);
    INSERT INTO tv_versions(id,entry_id,target_id,acquisition_id,facts_json,created_at)
    VALUES(8,1,4,1,'{"source":{"ref":{"clientId":"b","nativeId":"hash"},"provider":"index","offerKey":"key"}}','${end}'),
          (9,1,4,2,'{"source":{"ref":{"clientId":"a","nativeId":"hash"},"manifest":{"infoHash":"different"}}}','${end}');
    INSERT INTO managed_content_files(id,relative_path,size_bytes,probe_json,created_at)
    VALUES('f','path',10,'{}','${end}'),('g','other',20,'{}','${end}');
    INSERT INTO tv_version_files(version_id,entry_id,file_id,sequence) VALUES(8,1,'f',0),(9,1,'g',0);
    INSERT INTO tv_version_file_episodes(version_id,file_id,entry_id,episode_id) VALUES(8,'f',1,2),(9,'g',1,3);
    INSERT INTO cross_seed_file_history(source_id,torrent_id,operation_id,seeded_at)
    VALUES('f',3,'seed','${end}'),('gone',3,'seed','${end}');
  `);
  expect(db.query("SELECT * FROM lifecycle_acquisition_items ORDER BY 1,2").values())
    .toEqual([["tv:1","tv:4:1",1],["tv:1","tv:4:2",1],["tv:2","tv:4:3",0]]);
  expect(db.query("SELECT provider FROM lifecycle_releases WHERE id='offer:key'").values()).toEqual([["index"]]);
  expect(db.query("SELECT * FROM lifecycle_transfer_files ORDER BY 1,2").values())
    .toEqual([["torrent:2","managed:f"],["torrent:3","managed:f"]]);
});
