import type { Database } from "bun:sqlite";
import path from "node:path";
import { randomUUID } from "node:crypto";
import type { AppSettings } from "@podible/application/settings-schema";
import { sql, typedAll } from "@podible/database";
import type { Event, Receipt } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { observeRecoveryMount, observeRecoveryView, recoveryIdentity, recoveryStat,
  repairRecoveryView, type RecoveryMount } from "../../media/recovery-filesystem";
import { withKeyedMutex } from "../keyed-mutex";
import { settings as settingsStore } from "./accounts";
import { clearTarget } from "@podible/lifecycle/engine-commit";
import { awaitingEffect, decide, emptySlice, lastDecision, runEffect } from "@podible/lifecycle/engine-decision";
import { videoSourceSeal } from "../../media/video-storage";
import { readViewSource } from "./engine-request";
import { videoLink, publicationViewRows } from "../../db/lifecycle/video-links";
import { contentFile, resolveVideoLinks } from "../../media/publication";
import type { PublishedViewEntry as Entry } from "../../media/library-view";
type Selection = {
  item: string; version: string; publisher: string | null; busy: number; suspended: number;
  requests: string;
};

function observe(db: Database, family: "movie" | "tv", mount: RecoveryMount, entry: Entry) {
  const selected = typedAll(db, sql<Selection>`
    SELECT p.item_id AS item,p.version_id AS version,p.publisher_id AS publisher,
      EXISTS(SELECT 1 FROM lifecycle_suspensions s WHERE s.item_id=p.item_id) AS suspended,
      (EXISTS(SELECT 1 FROM lifecycle_publications q WHERE q.item_id=p.item_id AND q.status='staged')
        OR EXISTS(SELECT 1 FROM lifecycle_acquisition_items c JOIN lifecycle_acquisitions a ON a.id=c.acquisition_id
          WHERE c.item_id=p.item_id AND c.reserved=1 AND a.status='open')) AS busy,
      (SELECT json_group_array(d.id ORDER BY d.id) FROM lifecycle_demands d
        WHERE d.item_id=p.item_id AND d.withdrawn_at IS NULL) AS requests
    FROM lifecycle_publications p
    WHERE p.status='active' AND p.version_id=${family + ":" + entry.versionId}
      AND p.item_id IN (SELECT value FROM json_each(${JSON.stringify(entry.itemIds)}))
    ORDER BY p.item_id`);
  if (!selected.length) return;
  const view = observeRecoveryView(mount, [entry]);
  const link = path.join(mount.viewRoot, entry.relativePath);
  const target = selected[0]!.item;
  // A link observed in place has a narrower receipt than a publication.
  // Recheck it on every attempt. Never infer a version for upgrades from it.
  const sources = mount.state === "verified" && view.state === "missing" ?
    selected.map(({ item, version }) => {
      const row = videoLink(db,version,item);
      if (!row?.sourceSeal) return readViewSource(db,item,{link,object:entry.contentPath});
      if (row.relativePath!==entry.relativePath || path.join(mount.contentRoot,row.content)!==entry.contentPath ||
          row.sourceSeal!==videoSourceSeal(mount,row.content,row.sizeBytes)) return "unverified" as const;
      return {id:row.seal};
    }) : [];
  const source = sources.length ? recoveryStat(entry.contentPath) : null;
  const revision = fingerprint([selected, mount.evidence, link, entry.contentPath, view.fence,
    sources.map(v => v && v !== "unverified" ? v.id : v), recoveryIdentity(source)]);
  const event: Extract<Event, { kind: "view-observed" }> = {
    kind: "view-observed", target, revision, mount: mount.state, view: view.state,
    content: !sources.length ? "unknown" : !source ? "missing" :
      sources.every(v => v && v !== "unverified") ? "present" : "unknown",
    wanted: selected.some(row => row.requests !== "[]"),
    blocked: selected.length !== entry.itemIds.length || selected.some(row => !!row.busy || !!row.suspended),
  };
  return { event, view };
}

// A verified publication may have been interrupted before activation.
// Its private link uses the same additive repair decision and sender as a
// selected one. Only the original publication can vouch for a staged entry.
type StagedView = {
  publication: string; item: string; version: number;
  verify(entry: Entry): string;
};

export async function reconcileViews(db: Database, family: "movie" | "tv", settings: AppSettings, check: () => void,
  staged?: StagedView) {
  const kind = family === "movie" ? "movies" : "tv";
  const root = settings[kind].managedRoot;
  const store = settingsStore(db, check);
  const mount = () => observeRecoveryMount(store, root, kind);
  await withKeyedMutex({ kind: "publication", key: path.join(root, "views", "plex", kind) }, async () => {
    check();
    const current = mount();
    const entries:Entry[]=[];
    if (staged) {
      const row=videoLink(db,family+":"+staged.version,staged.item);
      if (!row) throw Error("Unverified pending view");
      entries.push({versionId:staged.version,itemIds:[staged.item],relativePath:row.relativePath,
        contentPath:contentFile(current.contentRoot,row.content).contentPath,sizeBytes:row.sizeBytes});
    } else {
      entries.push(...resolveVideoLinks(publicationViewRows(db,family,undefined,false),
        {...current,serverViewRoot:settings[kind].plexViewPath}));
    }
    function inspect(mount: RecoveryMount, entry: Entry) {
      if (!staged) return observe(db,family,mount,entry);
      const view=observeRecoveryView(mount,[entry]);
      const evidence=staged.verify(entry);
      const revision=fingerprint([staged.publication,evidence,entry.relativePath,entry.contentPath,mount.evidence,view.fence]);
      const event:Extract<Event,{kind:"view-observed"}>={kind:"view-observed",target:staged.item,revision,
        mount:mount.state,view:view.state,content:"present",wanted:true,blocked:!!view.update};
      return {event,view};
    }
    const failures: unknown[] = [];
    const origin = { target: "view-repair:" + family + (staged ? ":"+staged.publication : "") };

    // Serialize repairs to this view. If the worker stopped after committing
    // a grant, report against that exact intent, even if its item disappeared.
    // Another connection may already have settled it while we were waiting.
    const settle = () => {
      check();
      const pending = lastDecision(db, origin.target);
      if (!pending?.last || pending.input.event.kind !== "view-observed") return;
      const { event } = pending.input;
      runEffect(pending.last, action => {
        if (action.kind !== "repair-view" || action.target !== event.target || action.revision !== event.revision)
          throw Error("Unexpected library view authorization");
        const freshMount = mount();
        const matches = entries.filter(e => e.itemIds.includes(action.target)).flatMap(entry => {
          const fresh = inspect(freshMount,entry);
          return fresh && fresh.event.revision === action.revision ? [{ entry, view: fresh.view }] : [];
        });
        let result: Receipt["result"] = { kind: "refused", reason: "stale" };
        if (matches.length === 1 && store.readSettings()?.[kind].managedRoot === root) {
          const { entry, view } = matches[0]!;
          try {
            repairRecoveryView(freshMount, [entry], view);
            result = { kind: "view-repaired", target: action.target, revision: action.revision };
          } catch (error) {
            // A write can fail after creating the link. Preserve that uncertainty
            // and require a new observation before any subsequent grant.
            failures.push(error);
            result = { kind: "unknown", reason: "uncertain-effect" };
          }
        }
        return { result };
      }, receipt => decide(db, pending.state, {
        id: receipt.receipt.intent + ":receipt", at: receipt.receipt.at, event: receipt,
      }, undefined, origin));
      // The observation and any resulting repair are now settled. A later
      // scan always starts from fresh ownership and filesystem evidence.
      const settled=lastDecision(db,origin.target);
      if (!settled?.last || awaitingEffect(settled.last) || settled.state.wakes.length)
        throw Error("Incomplete view repair");
      clearTarget(db,origin.target,settled.turn);
    };
    if (lastDecision(db, origin.target)?.input.event.kind === "view-observed")
      db.transaction(settle).immediate();
    // Read and validate the full manifest once on the healthy path. Only a
    // discrepancy needs a per-entry snapshot and publication proof.
    const scan = observeRecoveryView(current, entries);
    for (const [index, entry] of entries.entries()) {
      if (scan.files[index]?.presence === "present") continue;
      check();
      const observation = inspect(current,entry);
      if (!observation || observation.view.state === "present") continue;
      const { event } = observation;
      const state = emptySlice([{ scope: "publication", id: event.target, revision: event.revision }]);
      const input = { id: randomUUID(), event, at: new Date().toISOString() };
      db.transaction(() => {
        // Finish a racing grant before recording a new head for this view.
        settle();
        decide(db, state, input, undefined, origin);
      }).immediate();
      // Commit before touching the filesystem. Repeat the ownership and
      // physical checks under the writer lock before the additive link.
      db.transaction(settle).immediate();
    }
    if (staged && (failures.length || observeRecoveryView(mount(),entries).state!=="present"))
      throw Error("Cannot restore verified publication");
    if (failures.length) throw new AggregateError(failures, "Could not verify every library view");
  });
}
