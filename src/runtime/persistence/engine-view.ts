import type { Database } from "bun:sqlite";
import path from "node:path";
import { randomUUID } from "node:crypto";
import type { AppSettings } from "@podible/application/settings-schema";
import { sql, typedAll } from "@podible/database";
import { emptySlice } from "@podible/engine/step";
import type { Event, Receipt } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { observeRecoveryMount, observeRecoveryView, recoveryIdentity, recoveryStat,
  repairRecoveryView, type RecoveryMount } from "../../media/recovery-filesystem";
import { withKeyedMutex } from "../keyed-mutex";
import { settings as settingsStore } from "./accounts";
import { decide } from "./engine-decision";
import { readViewSource } from "./engine-request";
import { videoView } from "./engine-video-output";

type Entry = ReturnType<typeof videoView>[number];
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
    WHERE p.status='active' AND p.version_id=${family + ":" + entry.id}
      AND p.item_id IN (SELECT value FROM json_each(${JSON.stringify(entry.items)}))
    ORDER BY p.item_id`);
  if (!selected.length) return;
  const view = observeRecoveryView(mount, [entry]);
  const link = path.join(mount.viewRoot, entry.relativePath);
  const target = selected[0]!.item;
  // These are the exact objects from the publication receipt. Do not infer
  // ownership from the managed filename, the file size or the title.
  const sources = mount.state === "verified" && view.state === "missing" ?
    selected.map(({ item }) => readViewSource(db, item, { link, object: entry.contentPath })) : [];
  const source = sources.length ? recoveryStat(entry.contentPath) : null;
  const revision = fingerprint([selected, mount.evidence, link, entry.contentPath, view.fence,
    sources.map(v => v && v !== "unverified" ? v.id : v), recoveryIdentity(source)]);
  const event: Extract<Event, { kind: "view-observed" }> = {
    kind: "view-observed", target, revision, mount: mount.state, view: view.state,
    content: !sources.length ? "unknown" : !source ? "missing" :
      sources.every(v => v && v !== "unverified") ? "present" : "unknown",
    wanted: selected.some(row => row.requests !== "[]"),
    blocked: selected.length !== entry.items.length || selected.some(row => !!row.busy || !!row.suspended),
  };
  return { event, view };
}

export async function reconcileViews(db: Database, family: "movie" | "tv", settings: AppSettings, check: () => void) {
  const kind = family === "movie" ? "movies" : "tv";
  const root = settings[kind].managedRoot;
  const store = settingsStore(db, check);
  const mount = () => observeRecoveryMount(store, root, kind);
  await withKeyedMutex({ kind: "publication", key: path.join(root, "views", "plex", kind) }, async () => {
    check();
    const current = mount();
    const entries = videoView(db, family, current.contentRoot).filter(entry => entry.visible);
    // Read and validate the full manifest once on the healthy path. Only a
    // discrepancy needs a per-entry snapshot and publication proof.
    const scan = observeRecoveryView(current, entries);
    const failures: unknown[] = [];
    for (const [index, entry] of entries.entries()) {
      if (scan.files[index]?.presence === "present") continue;
      check();
      const observation = observe(db, family, current, entry);
      if (!observation || observation.view.state === "present") continue;
      const { event } = observation;
      const state = emptySlice([{ scope: "publication", id: event.target, revision: event.revision }]);
      const input = { id: randomUUID(), event, at: new Date().toISOString() };
      let next = state;
      const grant = db.transaction(() => {
        check();
        return decide(db, state, input, (_, projected) => { next = projected; }).effects[0];
      }).immediate();
      if (!grant || next === state) continue;
      const action = grant.action;
      if (action.kind !== "repair-view" || action.target !== event.target || action.revision !== event.revision)
        throw Error("Unexpected library view authorization");

      // Commit the grant first. Repeat the ownership and physical checks
      // under the writer lock immediately before the additive link operation.
      db.transaction(() => {
        check();
        const freshMount = mount();
        const fresh = observe(db, family, freshMount, entry);
        let result: Receipt["result"] = { kind: "refused", reason: "stale" };
        if (fresh && fresh.event.revision === action.revision &&
            store.readSettings()?.[kind].managedRoot === root) {
          try {
            repairRecoveryView(freshMount, [entry], fresh.view);
            result = { kind: "view-repaired", target: action.target, revision: action.revision };
          } catch (error) {
            // A write can fail after creating the link. Preserve that uncertainty
            // and require a new observation before any subsequent grant.
            failures.push(error);
            result = { kind: "unknown", reason: "uncertain-effect" };
          }
        }
        const at = new Date().toISOString();
        const receipt = { intent: grant.id, at, result };
        decide(db, next,
          { id: grant.id + ":receipt", at, event: { kind: "receipt", receipt } });
      }).immediate();
    }
    if (failures.length) throw new AggregateError(failures, "Could not verify every library view");
  });
}
