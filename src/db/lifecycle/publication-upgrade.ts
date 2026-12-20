import type { Database } from "bun:sqlite";
import { fingerprint } from "@podible/lifecycle/rankings";
import { AttemptStore, VersionStore } from "@podible/lifecycle/store";
import { videoQualityPolicySchema } from "@podible/video/quality";
import { publicationCursor, verificationStage } from "../../media/publication-cursor";
import { RetentionRepo } from "../../media/retention-repo";
import { readMovieIntake } from "../../movies/acquisition-state";
import { MovieRepo } from "../../movies/repo";
import { TvRepo } from "../../tv/repo";
import { readTvSeasonPromotion, tvSeasonPromotionSchema } from "../../tv/season-promotion";
import { executionJoin } from "../execution-link";
import { SettingsStore } from "../settings-store";
import { versionDownloads } from "./origins";
import { assertPublicationLinks } from "./publication-reads";
import { pendingPublications, publicationOwner, publisherExecution } from "./publications";
import { attributedVideoVersions } from "./video-versions";

// Only the old worker's sealed verification wait can bridge an interrupted
// publish. Missing evidence stays unpinned for requireRecoverablePublication.
export function migrateScreenPublications(db:Database) {
  const store = new VersionStore(db);
  const attempts = new AttemptStore(db);
  for (const family of ["movie","tv"] as const) {
    const rows = db.query<{target_id:number;version_id:number;expected_revision:number;created_at:string},[]>(
      `SELECT * FROM ${pendingPublications(db,family)}`).all();
    for (const {target_id:target,version_id:id,expected_revision:revision,created_at:at} of rows) {
      const scope = family+":"+target, version = family+":"+id;
      if (!db.query("SELECT 1 FROM lifecycle_publication_scopes WHERE id=? AND revision=?").get(scope,revision)) continue;
      const owner = publicationOwner(db,family,target);
      if (!owner || !publisherExecution(db,family,owner)) continue;
      const publisher = family+":"+owner;
      const job = db.query<{id:number;execution_generation:number;state_json:string;decision_json:string;reason:string},
        [string,number,string,string]>(`SELECT j.id,j.execution_generation,o.state_json,a.decision_json,a.reason
        FROM jobs j ${executionJoin} JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
        JOIN ${attributedVideoVersions(db,family)} v ON v.storage_id=? AND v.acquisition_id=?
        WHERE a.id=? AND a.status='open' AND o.stage=?`)
        .get(version,owner,publisher,verificationStage);
      if (!job?.state_json || !job.decision_json) continue;
      const cursor = publicationCursor.parse(JSON.parse(job.state_json));
      const identity = cursor.identity;
      if (!cursor.source.startsWith("plex:") || !identity || typeof identity!=="object" || Array.isArray(identity) ||
          identity.acquisitionId!==owner || identity.versionId!==id || !Array.isArray(identity.items)) continue;
      assertPublicationLinks(db,family,target);
      const sources = versionDownloads(db,version);
      if (sources.length!==1 || attempts.authority(publisher)==="unknown") continue;
      const readOnly = () => { throw Error("Publication upgrade evidence must be read-only"); };
      const expected = new Map<string,string|null>();
      if (family==="movie") {
        const intake = readMovieIntake(job.decision_json);
        const receipt = intake?.publication;
        const movie = new MovieRepo(db,readOnly).target(target);
        if (!movie || !receipt || receipt.jobId!==job.id || receipt.acquisitionId!==owner ||
            receipt.targetId!==target || receipt.versionId!==id || receipt.revision!==revision ||
            receipt.configuration!==identity.configuration || identity.items.length!==1 || identity.items[0]!==target ||
            receipt.downloadId!==sources[0]!.id || receipt.offerKey!==sources[0]!.offer_key) continue;
        // Exact revision 38 reviewedSelection input, including the incumbent.
        const baseline = fingerprint([{media:family,targetId:target},owner,[job.execution_generation,
          receipt.configuration,revision,movie.active_version_id,videoQualityPolicySchema.parse(JSON.parse(movie.policy_json)),
          new SettingsStore(db,readOnly).readSettings()?.movies.maximumReleaseBytes,intake.manualOffer?.key,intake.feedOffers?.map(o=>o.key)]]);
        const choice = attempts.decisions(publisher,scope).at(-1);
        if (choice?.event!=="candidate-selected") continue;
        const selected = JSON.parse(choice.reference);
        if (selected.baseline!==baseline || selected.releaseId!=="offer:"+receipt.offerKey ||
            selected.position!==receipt.attempt) continue;
        expected.set(scope,movie.active_version_id===null ? null : "movie:"+movie.active_version_id);
      } else {
        const promotion = tvSeasonPromotionSchema.safeParse(JSON.parse(job.decision_json).seasonPromotion);
        const tv = new TvRepo(db,readOnly);
        const request = tv.acquisition(owner)?.request_id;
        if (!promotion.success || !request || !identity.promotion || job.reason!=="upgrade") continue;
        const saved = promotion.data;
        const season = readTvSeasonPromotion({tv,retention:new RetentionRepo(db,readOnly)},target,request,saved.season);
        if (!season || saved.revision!==revision || saved.fingerprint!==season.intent.fingerprint ||
            !Bun.deepEquals(saved.episodeIds,season.intent.episodeIds) || !Bun.deepEquals(identity.items,saved.episodeIds)) continue;
        for (const row of season.selections) expected.set(scope+":"+row.episode_id,"tv:"+row.version_id);
      }
      store.migrateDestinationPin(scope,version,publisher,revision,expected,at);
    }
  }
}
