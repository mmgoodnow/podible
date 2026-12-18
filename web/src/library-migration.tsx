import { useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type { MigrationPlan } from "../../src/media/library-migration";
import { rpc, useTRPC } from "./rpc";
import { metricBytes } from "./transfer-metrics-model";
import "./library-migration.css";

const names = { radarr: "Radarr", sonarr: "Sonarr" } as const;
type Source = keyof typeof names;
type Scanned = Extract<MigrationPlan["sources"][number], { state: "scanned" }>;
type Step = "sources" | "review" | "rehearsal" | "handoff";
const steps = { sources: "Sources", review: "Migration plan", rehearsal: "Stage a title", handoff: "Cutover checklist" } satisfies Record<Step, string>;
const number = (n: number) => n.toLocaleString();
const reasons = {
  "missing-identity": "No catalog ID to match",
  "ambiguous-identity": "More than one exact match",
  "unknown-source-status": "Source did not report files or monitoring",
  "check-files": "Verify the exact files before adopting",
  "carry-wanted": "Keep on the wanted list",
  "unmonitored": "Unmonitored",
} satisfies Record<Scanned["review"][number]["reason"], string>;

function Inventory() {
  const trpc=useTRPC(), cache=useQueryClient();
  const [directory,setDirectory]=useState("");
  const [transmission,setTransmission]=useState(true);
  const [offset,setOffset]=useState(0);
  const [query,setQuery]=useState("");
  const [selected,setSelected]=useState("");
  const options=trpc.adminWeb.importReview.queryOptions({offset,query});
  const {data,isError,isFetching}=useQuery({...options,placeholderData:previous=>previous});
  async function refresh() {
    setOffset(0); setQuery(""); setSelected("");
    await cache.invalidateQueries({queryKey:trpc.adminWeb.importReview.queryKey()});
  }
  const scan=useMutation(trpc.adminWeb.importInventory.mutationOptions({onSuccess:refresh}));
  const confirm=useMutation(trpc.adminWeb.confirmImport.mutationOptions({onSuccess:refresh}));
  const busy=scan.isPending || confirm.isPending;
  return <section className="migration-section" aria-label="Existing files and seeds">
    <div className="migration-section-heading"><h3>Existing files and seeds</h3>
      <p>Record what you already have. Files stay in place and torrents keep running. This won’t start downloads or publish anything.</p></div>
    <form className="migration-actions" onSubmit={e=>{e.preventDefault(); confirm.reset();
      scan.mutate({directory:directory.trim() || undefined,transmission});}}>
      <label>Library directory (optional) <input value={directory} onChange={e=>setDirectory(e.currentTarget.value)}
        placeholder="/media/library" /></label>
      <label><input type="checkbox" checked={transmission} onChange={e=>setTransmission(e.currentTarget.checked)} /> Include Transmission</label>
      <button disabled={busy || (!transmission && !directory.trim())}>{scan.isPending?"Reading inventory...":"Import inventory"}</button>
    </form>
    {(isError || scan.isError || confirm.isError) && <p role="alert">Could not update the inventory. Check the directory and connection, then scan again.</p>}
    {data && <><p>{number(data.files)} files · {number(data.transfers)} imported torrents</p>
      {data.unresolved>0 && <details open>
        <summary><strong>Needs review · {number(data.unresolved)}</strong></summary>
        <p>These files are protected. Confirming the title won’t mark a file playable or allow removal.</p>
        {data.review.map(row=><div className="migration-report" key={row.id}>
          <strong style={{overflowWrap:"anywhere"}}>{row.label}</strong>
          {row.size===null ? <p>Waiting for file information. Scan again later.</p> :
            <div className="migration-actions"><span>{row.torrent?"Torrent":"File"} · {metricBytes(row.size)}</span>
              {selected!==row.id ? <button type="button" className="secondary" disabled={busy}
                onClick={()=>{setSelected(row.id); setQuery("");}}>Match to title</button> :
              <><input aria-label="Search library titles" placeholder="Search library titles" value={query}
                onChange={e=>setQuery(e.currentTarget.value)} />
                {query && !isFetching && !data.items.length && <span>No matching library items</span>}
                {!isFetching && data.items.map(item=><button key={item.id} type="button" className="secondary" disabled={busy}
                  onClick={()=>{scan.reset(); confirm.mutate({id:row.id,evidence:row.evidence,item:item.id});}}>Confirm {item.title}</button>)}</>}
            </div>}
        </div>)}
        {offset>0 && <button type="button" className="secondary" onClick={()=>setOffset(offset-25)}>Previous</button>}
        {offset+25<data.unresolved && <button type="button" className="secondary" onClick={()=>setOffset(offset+25)}>Next</button>}
      </details>}</>}
  </section>;
}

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

function Rehearsal({ scanned, scanAgain }: { scanned: Scanned[]; scanAgain: () => void }) {
  const trpc = useTRPC(), cache = useQueryClient();
  const statusOptions = trpc.adminWeb.migrationRehearsal.queryOptions({}, { refetchOnWindowFocus: true });
  const status = useQuery(statusOptions);
  const [picked, select] = useState(""), [sourceRoot, setSourceRoot] = useState("");
  const candidates = scanned.flatMap(scan => scan.stageCandidates.flatMap(item => item.catalogId === null ? [] : [{
    source: scan.source, sourceId: item.sourceId, catalogId: item.catalogId, title: item.title, key: `${scan.source}:${item.sourceId}`,
  }]));
  const plan = candidates.find(item => item.key === picked);
  const prepare = useMutation(trpc.adminWeb.prepareMigrationRehearsal.mutationOptions({
    onSuccess: value => { cache.setQueryData(statusOptions.queryKey, value); },
  }));
  const advance = useMutation({
    async mutationFn(input: { id: string; action: "stage" | "roll-back" }) {
      for (let batch = 0; batch < 32; batch++) {
        const value = await rpc.adminWeb.advanceMigrationRehearsal.mutate(input);
        cache.setQueryData(statusOptions.queryKey,value);
        if (!value.rehearsal || value.rehearsal.issue || value.rehearsal.phase === "staged" || value.rehearsal.phase === "rolled-back") break;
      }
    },
  });
  const run = status.data?.rehearsal, active = run && run.phase !== "rolled-back";
  const busy = status.isPending || prepare.isPending || advance.isPending;
  return <section className="migration-section" aria-label="Stage a title">
    <div className="migration-section-heading"><h3>Rehearse with one title</h3>
      <p>Hardlink the exact movie or episode files into an isolated directory on the same filesystem. This does not publish media, change Plex, or touch any torrent or cross-seed registration.</p></div>
    {status.isPending && <p role="status">Checking for a saved rehearsal...</p>}
    {status.isError && <p role="alert">Could not load the rehearsal. <button type="button" className="settings-text-button" onClick={() => void status.refetch()}>Try again</button></p>}
    {run && <div className="migration-note" data-attention={!!run.issue || undefined}>
      <strong>{run.title} · {run.phase === "staged" ? "Staging verified" : run.phase === "rolled-back" ? "Rehearsal rolled back"
        : run.phase === "planned" ? "File plan saved" : run.phase === "rolling-back" ? "Rollback in progress" : "Staging in progress"}</strong>
      <p role="status">{number(run.processed)} of {number(run.total)} files checked · {metricBytes(run.bytes)} · {names[run.source]}</p>
      {run.issue && <p role="alert">{run.issue}</p>}
      {run.phase === "staged" && <p>The links are staged outside the live library. Nothing was moved, copied, or published.</p>}
      {run.phase === "rolled-back" && <p>Staged links were removed from the rehearsal area. Retained links and original files were not deleted.</p>}
    </div>}
    {active ? <div className="migration-actions">
      <button className="secondary" type="button" disabled={busy} onClick={() => advance.mutate({ id: run.id, action: "roll-back" })}>
        {run.phase === "rolling-back" ? "Continue rollback" : "Roll back rehearsal"}</button>
      {run.phase !== "staged" && run.phase !== "rolling-back" && <button type="button" disabled={busy}
        onClick={() => advance.mutate({ id: run.id, action: "stage" })}>{run.phase === "planned" ? "Stage files" : "Continue staging"}</button>}
    </div> : candidates.length > 0 ? <form className="migration-section" onSubmit={event => {
      event.preventDefault();
      if (plan && sourceRoot.trim() && !busy && !status.isError) {
        advance.reset();
        prepare.mutate({ source: plan.source, sourceId: plan.sourceId, catalogId: plan.catalogId, sourceRoot: sourceRoot.trim() });
      }
    }}>
      <div className="migration-rehearsal-field"><label htmlFor="migration-rehearsal-title">Title</label>
        <select id="migration-rehearsal-title" value={picked} onChange={event => select(event.target.value)} disabled={busy}>
          <option value="">Choose from the scan</option>
          {candidates.map(item => <option key={item.key} value={item.key}>{item.title} ({names[item.source]})</option>)}
        </select>
      </div>
      <div className="migration-rehearsal-field"><label htmlFor="migration-rehearsal-source">Approved legacy media directory</label>
        <input id="migration-rehearsal-source" value={sourceRoot} onChange={event => setSourceRoot(event.target.value)}
          aria-describedby="migration-rehearsal-source-help" placeholder="/media/Movies" disabled={busy} maxLength={4096} />
        <small id="migration-rehearsal-source-help">Use the exact directory Podible can see. The selected title must be inside it, and it must be separate from the Podible root.</small>
      </div>
      <div className="migration-actions"><button type="submit" disabled={!plan || !sourceRoot.trim() || busy || status.isError}>
        {prepare.isPending ? "Checking exact files..." : "Prepare file plan"}</button></div>
    </form> : <div className="migration-actions"><p>No eligible staging candidates are loaded.</p>
      <button type="button" className="secondary" onClick={scanAgain}>Scan sources first</button></div>}
    {advance.isPending && <p role="status">Checking and applying small batches. You can resume from the last saved batch.</p>}
    {prepare.error && <p role="alert">{prepare.error.message}</p>}
    {advance.error && <p role="alert">{advance.error.message}</p>}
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
  const total = scanned.reduce((sum,result) => sum + result.total,0);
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
        aria-current={step === key ? "step" : undefined} disabled={query.isFetching || (key === "review" && !plan)} onClick={() => go(key)}>
        <span aria-hidden="true">{index + 1}</span>{steps[key]}
      </button>)}
    </nav>
    {step === "sources" && <Inventory />}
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
      <div className="migration-section-heading"><h3>{scanned.length ? `${number(total)} ${total === 1 ? "title" : "titles"} found` : "No source could be scanned"}</h3>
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
    {step === "rehearsal" && <Rehearsal scanned={scanned} scanAgain={() => go("sources")} />}
    {step === "handoff" && <section className="migration-section" aria-label="Handoff requirements">
      <div className="migration-section-heading"><h3>Not ready to switch</h3><p>A single-title rehearsal does not adopt media or change the live library.</p></div>
      <ol className="migration-checklist">
        <li><strong>Stage and check files.</strong> Verify exact movie versions and episode coverage, then hardlink or copy into the managed library with room for rollback.</li>
        <li><strong>Carry over monitoring and quality rules.</strong> Preserve wanted titles without starting a library-wide search.</li>
        <li><strong>Preserve torrents and cross-seeds.</strong> Match the existing client registrations and their files, keep all tracker copies, and leave unverified or active jobs where they are. Use Import inventory on the Sources tab to record existing torrents.</li>
        <li><strong>Switch and verify.</strong> Save a final inventory, pause the old writers, verify playback in the existing Plex sections and check seeding. Keep original paths for rollback.</li>
      </ol>
      <aside className="migration-note" data-attention><strong>Do not stop Sonarr or Radarr based on this plan.</strong>
        <p>Bulk adoption, client migration, and a verified production switch are not available here.</p></aside>
      <div className="migration-actions"><button type="button" className="secondary" onClick={() => go(plan ? "review" : "sources")}>Back to the plan</button>
        <button type="button" onClick={() => go("rehearsal")}>Stage a title for rehearsal</button></div>
    </section>}
    {query.isError && <p role="alert">Podible could not prepare the plan. No changes were made. <button type="button" className="settings-text-button"
      disabled={query.isFetching} onClick={() => void scan()}>Try again</button></p>}
    {query.isFetching && <p className="sr-only" role="status">Reading the selected sources. Nothing is being changed.</p>}
  </div>;
}
