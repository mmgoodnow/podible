import { useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import type { MigrationPlan } from "../../src/media/library-migration";
import { useTRPC } from "./rpc";
import { metricBytes } from "./transfer-metrics-model";
import "./library-migration.css";

const names = { radarr: "Radarr", sonarr: "Sonarr" } as const;
type Source = keyof typeof names;
type Scanned = Extract<MigrationPlan["sources"][number], { state: "scanned" }>;
type Step = "sources" | "review" | "handoff";
const steps = { sources: "Sources", review: "Migration plan", handoff: "Cutover checklist" } satisfies Record<Step, string>;
const number = (n: number) => n.toLocaleString();
const reasons = {
  "missing-identity": "No catalog ID to match",
  "ambiguous-identity": "More than one exact match",
  "unknown-source-status": "Source did not report files or monitoring",
  "check-files": "Verify the exact files before adopting",
  "carry-wanted": "Keep on the wanted list",
  "unmonitored": "Unmonitored",
} satisfies Record<Scanned["review"][number]["reason"], string>;

function SourceReport({ result }: { result: MigrationPlan["sources"][number] }) {
  const source = names[result.source];
  if (result.state !== "scanned") return <section className="migration-report" aria-label={source}>
    <div className="migration-report-heading"><h4>{source}</h4><span className="migration-badge" data-attention>{result.state === "not-configured" ? "Not connected" : "Scan failed"}</span></div>
    <p>{result.message}</p>
  </section>;
  return <section className="migration-report" aria-label={source}>
    <div className="migration-report-heading"><h4>{source}</h4><span className="migration-badge">{number(result.total)} {result.source === "radarr" ? "movies" : "shows"}</span></div>
    <dl className="migration-facts">
      <div><dt>Files reported by {source}</dt><dd>{number(result.withFiles)}</dd></div>
      <div><dt>Titles with media recorded in Podible</dt><dd>{number(result.withRecordedMedia)}</dd></div>
      <div><dt>Monitored without reported files</dt><dd>{number(result.wantedWithoutFiles)}</dd></div>
      <div><dt>Catalog identity needs review</dt><dd>{number(result.identityReview)}</dd></div>
      {result.unknownStatus > 0 && <div><dt>Incomplete source information</dt><dd>{number(result.unknownStatus)}</dd></div>}
    </dl>
    {result.reviewCount > 0 && <details>
      <summary><strong>Review titles</strong> <span className="settings-note">({number(result.reviewCount)})</span></summary>
      {result.review.length < result.reviewCount && <p className="settings-note">Showing the first {result.review.length}, with identity problems first.</p>}
      <ul className="migration-rows">
        {result.review.map((item, index) => <li key={`${item.sourceId}:${index}`}>
          <div><strong>{item.title}{item.year ? ` (${item.year})` : ""}</strong><small>{reasons[item.reason]}
            {item.episodeFiles !== null && item.episodeFiles > 0 ? ` · ${number(item.episodeFiles)} episode files reported` : ""}</small></div>
          <small>{item.recordedFiles === null ? "Local match unverified" :
            item.recordedFiles === 0 ? "No media recorded in Podible" :
            result.source === "sonarr" ? `${number(item.recordedFiles)} episodes recorded in Podible` : "Version recorded in Podible"}</small>
        </li>)}
      </ul>
    </details>}
  </section>;
}

export function LibraryMigration({ openIntegrations }: { openIntegrations: () => void }) {
  const trpc = useTRPC();
  const [sources, setSources] = useState<Source[]>(["radarr", "sonarr"]);
  const [step, setStep] = useState<Step>("sources");
  const nav = useRef<HTMLElement>(null);
  const query = useQuery(trpc.adminWeb.migrationPlan.queryOptions({ sources }, {
    enabled: false, retry: false, refetchOnWindowFocus: false, trpc: { abortOnUnmount: true },
  }));
  const plan = !query.isError ? query.data : undefined;
  const scanned = plan?.sources.filter((result): result is Scanned => result.state === "scanned") ?? [];
  function go(next: Step) {
    setStep(next);
    // The step heading is in the same place, even when reviewing a long list.
    nav.current?.scrollIntoView({ block: "nearest" });
  }
  async function scan() {
    if (!sources.length || query.isFetching) return;
    const result = await query.refetch();
    if (result.isSuccess) go("review");
  }
  function toggle(source: Source, checked: boolean) {
    setSources(Object.keys(names).filter((name): name is Source => name === source ? checked : sources.includes(name as Source)));
    setStep("sources");
  }
  return <div className="migration-workspace">
    <nav ref={nav} aria-label="Migration steps" className="migration-steps">
      {(Object.keys(steps) as Step[]).map((key, index) => <button type="button" className="secondary" key={key}
        aria-current={step === key ? "step" : undefined} disabled={query.isFetching || (key !== "sources" && !plan)} onClick={() => go(key)}>
        <span aria-hidden="true">{index + 1}</span>{steps[key]}
      </button>)}
    </nav>
    {step === "sources" && <section className="migration-section" aria-label="Scan your libraries">
      <div className="migration-section-heading"><h3>Scan your libraries</h3>
        <p>Use the Sonarr and Radarr connections already saved in Settings. This scan only reads their title and file-count summaries.</p></div>
      <fieldset className="migration-sources" disabled={query.isFetching}>
        <legend>Include in the scan</legend>
        {(Object.keys(names) as Source[]).map(source => <label key={source}>
          <input type="checkbox" checked={sources.includes(source)} onChange={event => toggle(source, event.currentTarget.checked)} />
          <span><strong>{names[source]}</strong><small>{source === "radarr" ? "Movies and monitoring" : "TV shows and reported episode files"}</small></span>
        </label>)}
      </fieldset>
      <aside className="migration-note"><strong>Keep the old stack running.</strong><p>Nothing will be imported, moved, searched for, or deleted. Changes you haven't saved in Settings are not used.</p></aside>
      <div className="migration-actions"><button className="secondary" type="button" onClick={openIntegrations}>Connection settings</button>
        <button type="button" disabled={!sources.length || query.isFetching} onClick={() => void scan()}>
          {query.isFetching ? "Scanning sources..." : "Scan and review"}
        </button></div>
    </section>}
    {step === "review" && plan && <section className="migration-section" aria-label="Review migration plan">
      <div className="migration-section-heading"><h3>{scanned.length ? `${number(scanned.reduce((sum, result) => sum + result.total, 0))} titles found` : "No source could be scanned"}</h3>
        <p>{scanned.length < sources.length ? "This plan is incomplete. Fix any connection errors before relying on the totals."
          : "Plan to bring over everything that can be verified. Matches use catalog IDs, not titles. Files still need checking."}</p></div>
      <div className="migration-destination"><div><p className="migration-label">Destination</p>
        {plan.destination.root ? <code>{plan.destination.root}</code> : <strong>No shared library root configured</strong>}</div>
        <div><p className="migration-label">Free space</p><strong>{plan.destination.freeBytes === null ? "Not measured" : metricBytes(plan.destination.freeBytes)}</strong></div>
        <p className="settings-note">{plan.destination.state === "unavailable" ? "Podible could not read this destination. Check its path and mount."
          : "Available space is not a staging estimate. Copy and hardlink requirements need a file-level scan."}</p>
      </div>
      {plan.sources.map(result => <SourceReport key={result.source} result={result} />)}
      <p className="settings-note">Scanned {new Date(plan.observedAt).toLocaleString()}. Podible's recorded versions are not a fresh Plex or filesystem check.</p>
      <div className="migration-actions"><button type="button" className="secondary" disabled={query.isFetching} onClick={() => void scan()}>
        {query.isFetching ? "Rescanning..." : "Rescan sources"}</button>
        <button type="button" disabled={query.isFetching} onClick={() => go("handoff")}>Review cutover checklist</button></div>
    </section>}
    {step === "handoff" && <section className="migration-section" aria-label="Handoff requirements">
      <div className="migration-section-heading"><h3>Not ready to switch</h3><p>This version prepares a preview. It cannot stage or switch the library yet.</p></div>
      <ol className="migration-checklist">
        <li><strong>Stage and check files.</strong> Verify exact movie versions and episode coverage, then hardlink or copy into the managed library with room for rollback.</li>
        <li><strong>Carry over monitoring and quality rules.</strong> Preserve wanted titles without starting a library-wide search.</li>
        <li><strong>Preserve torrents and cross-seeds.</strong> Match the existing client registrations and their files, keep all tracker copies, and leave unverified or active jobs where they are. The torrent client is not scanned by this preview.</li>
        <li><strong>Switch and verify.</strong> Save a final inventory, pause the old writers, verify playback in the existing Plex sections and check seeding. Keep original paths for rollback.</li>
      </ol>
      <aside className="migration-note" data-attention><strong>Do not stop Sonarr or Radarr based on this plan.</strong>
        <p>No operations to stage, switch, or clean up are available here.</p></aside>
      <div className="migration-actions"><button type="button" className="secondary" onClick={() => go("review")}>Back to the plan</button></div>
    </section>}
    {query.isError && <p role="alert">Podible could not prepare the plan. No changes were made. <button type="button" className="settings-text-button"
      disabled={query.isFetching} onClick={() => void scan()}>Try again</button></p>}
    {query.isFetching && <p className="sr-only" role="status">Reading the selected sources. Nothing is being changed.</p>}
  </div>;
}
