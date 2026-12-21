const $ = selector => document.querySelector(selector);
const number = n => n.toLocaleString("en-US");
const percent = n => (100 * n).toFixed(1) + "%";
const date = (s, options = { month: "short", day: "numeric" }) =>
  new Date(s).toLocaleDateString("en-US", { ...options, timeZone: "UTC" });
const palette = ["#254957", "#387479", "#50aaa1", "#8bcdc0", "#dfac50", "#e37e54",
  "#bb5260", "#826093", "#5878a9", "#95b4cb", "#b6b772", "#1e877e", "#f4b65c"];
let report, range = 0, scope = "split";
const groups = [
  { key: "app", name: "App", color: "#167f79" },
  { key: "tests", name: "Tests", color: "#edae4b" },
];
const selected = () => report[scope] ?? report;
const share = (n, total) => total ? percent(n / total) : "—";
const key = items => items.map(m => `<span style="--ink:${m.color}">${m.name}</span>`).join("");

const pageSize = 10;
let files = [], currentFile, page = 0;

function indexFiles({ dates, entries }) {
  return entries.map(({ path, cohorts }) => {
    const rows = Object.values(cohorts);
    const totals = dates.map((_, i) => rows.reduce((n, row) => n + row[i], 0));
    const peak = Math.max(...totals), now = totals.at(-1);
    return { path, cohorts, totals, peak, now, drop: peak - now };
  });
}

function fileList() {
  const query = $("#filter").value.trim().toLowerCase();
  const sort = $("#sort").value;
  const matches = files.filter(f => f.path.toLowerCase().includes(query));
  matches.sort((a, b) => (sort === "path" ? 0 : b[sort] - a[sort]) || a.path.localeCompare(b.path));
  page = Math.max(0, Math.min(page, Math.ceil(matches.length / pageSize) - 1));
  const start = page * pageSize;
  const rows = matches.slice(start, start + pageSize);
  $("#page").textContent = rows.length ? `${start + 1}–${start + rows.length} of ${number(matches.length)}` : "No matching files";
  $("#prev").disabled = !page;
  $("#next").disabled = start + pageSize >= matches.length;
  $("#file-rows").replaceChildren(...rows.map(f => {
    const link = document.createElement("a");
    link.className = "file";
    link.href = "#file=" + encodeURIComponent(f.path);
    link.setAttribute("aria-current", String(f === currentFile));
    const edge = f.totals.map((n, i) => `H${i}V${f.peak - n}`).join("");
    link.innerHTML = `<code></code><svg aria-hidden="true" preserveAspectRatio="none" viewBox="0 0 ${f.totals.length} ${f.peak || 1}">
      <path fill="#29998f" d="M0 ${f.peak}${edge}H${f.totals.length}V${f.peak}Z"/></svg>
      <span>${number(f.peak)}</span><b>${number(f.now)}</b>`;
    link.firstChild.textContent = f.path;
    return link;
  }));
}
$("#filter").oninput = $("#sort").onchange = () => { page = 0; fileList(); };
$("#prev").onclick = () => { page--; fileList(); };
$("#next").onclick = () => { page++; fileList(); };

// First announced release per numbered version, including limited previews.
const releases = [
  ["2025-12-11", "5.2", "introducing-gpt-5-2"],
  ["2026-02-05", "5.3", "introducing-gpt-5-3-codex", "Codex"],
  ["2026-03-05", "5.4", "introducing-gpt-5-4"],
  ["2026-04-23", "5.5", "introducing-gpt-5-5"],
  ["2026-06-26", "5.6", "previewing-gpt-5-6-sol", "Sol preview"],
  ["2026-09-03", "6", "gpt-6-astra", "Astra limited rollout"],
  ["2026-09-29", "6.1", "introducing-gpt-6-1-sol", "Sol"],
  ["2026-11-17", "6.2", "introducing-gpt-6-2-astra-sol", "Astra and Sol"],
  ["2026-12-11", "6.3", "introducing-gpt-6-3-astra", "Astra"],
].map(([day, version, slug, variant]) => ({
  day, version, name: ["GPT-" + version, variant].filter(Boolean).join(" "),
  url: `https://openai.com/index/${slug}/`,
}));

function releaseOverlay(events, x, width, bottom) {
  // Stack nearby labels on narrow screens without shifting the actual dates.
  const lanes = [];
  const compact = width < 750;
  const half = compact ? 20 : 26;
  let links = "", lines = "";
  for (const { index, day, version, url, name } of events) {
    const pos = x(index + 0.5);
    const center = Math.max(half, Math.min(pos, width - half));
    let lane = lanes.findIndex(end => center - half >= end);
    if (lane < 0) lane = lanes.length;
    lanes[lane] = center + half;
    const title = `${name} · ${date(day, {dateStyle:"long"})}`;
    links += `<a class="release" href="${url}" target="_blank" rel="noopener noreferrer"
      title="${title}" aria-label="${title}" style="left:${center}px;top:${lane * 34}px">
      ${compact ? "" : "GPT-"}${version}<small>${date(day)}</small></a>`;
    lines += `<path d="M${pos} 6V${bottom}" stroke="white" opacity=".8" stroke-width="2"/>
      <path d="M${pos} 6V${bottom}" stroke="#68469b" stroke-dasharray="4 3"/>
      <circle cx="${pos}" cy="6" r="3" fill="#68469b"/>`;
  }
  return { links, lines, offset: lanes.length * 34 };
}

// Shared axes and pointer/keyboard inspection for evenly spaced daily samples.
function plot(id, height, labels, min, max, format, marks, describe, events = []) {
  const el = $(id);
  const width = el.clientWidth, left = 46, right = width - 6, bottom = height - 24;
  const step = (right - left) / labels.length;
  const x = i => left + i * step;
  const y = value => bottom - (value - min) / (max - min) * (bottom - 10);
  const grid = [];
  for (let i = 0; i <= 4; i++) {
    const v = min + (max - min) * i / 4;
    grid.push(`<path stroke="#e1e8e6" d="M${left} ${y(v)}H${right}"/>
      <text x="${left - 8}" y="${y(v) + 4}" text-anchor="end">${format(v)}</text>`);
  }
  const ticks = Math.min(labels.length - 1, Math.max(1, Math.floor((width - left) / 85)));
  for (let i = 0; i <= ticks; i++) {
    const index = Math.round(i * (labels.length - 1) / (ticks || 1));
    const anchor = i === 0 ? "start" : i === ticks ? "end" : "middle";
    grid.push(`<text x="${x(index + 0.5)}" y="${height - 3}" text-anchor="${anchor}">${labels[index]}</text>`);
  }
  const { links, lines, offset } = releaseOverlay(events, x, width, bottom);
  el.innerHTML = `<svg height="${height + offset}"><g transform="translate(0 ${offset})">
    ${grid.join("")}${marks(x, y, step, lines)}</g></svg>${links}
    <output hidden style="top:${offset}px"><div></div></output>`;
  const tip = el.querySelector("output");
  let index = labels.length - 1;
  function show(i) {
    index = Math.max(0, Math.min(labels.length - 1, i));
    const pos = x(index + 0.5);
    tip.hidden = false;
    tip.style.left = pos + "px";
    tip.style.height = bottom + "px";
    tip.classList.toggle("right", pos > width / 2);
    const release = events.find(event => event.index === index);
    tip.firstChild.textContent = (release ? release.name + "\n" : "") + describe(index);
  }
  el.onpointermove = el.onpointerdown = e => {
    const rect = el.getBoundingClientRect();
    if (e.clientY - rect.top < offset) tip.hidden = true;
    else show(Math.floor((e.clientX - rect.left - left) / step));
  };
  el.onpointerleave = el.onblur = () => tip.hidden = true;
  el.onkeydown = e => {
    if (e.key === "Escape") tip.hidden = true;
    if (e.key === "ArrowRight") show(index + 1);
    if (e.key === "ArrowLeft") show(index - 1);
  };
}

function timeline() {
  const split = scope === "split";
  const file = scope === "file";
  const data = file ? currentFile : selected();
  const firstDate = report.days.slice(-range)[0].date;
  const days = file ? report.files.dates.filter(d => d >= firstDate).map(date => ({ date })) : data.days.slice(-range);
  const labels = days.map(d => date(d.date));
  const enabled = $("#releases").checked;
  const events = enabled ? releases.filter(r => r.day >= firstDate)
    .map(r => ({ ...r, index: days.findIndex(d => d.date >= r.day) }))
    .filter(r => r.index >= 0) : [];
  $("#release-note").textContent = !enabled ? "" : events.length
    ? "First announcement per version, including previews. Select a label for OpenAI’s post."
    : "No recorded launches in this range.";
  const bands = split ? groups.map(group => {
    const source = report[group.key];
    // Count net additions across the full history before taking a date slice.
    // Burndown estimates can drift slightly when tracking lines across moves.
    let count = 0;
    // Filtered histories can start later or end earlier than the repo.
    const byDate = new Map(source.days.map(day => [day.date, day]));
    const changes = report.days.map(({date}) =>
      byDate.get(date) ?? { date, added: 0, removed: 0, changed: 0 });
    const values = changes.map(day => count += day.added - day.removed);
    return { ...group, values: values.slice(-range), changes: changes.slice(-range) };
  }) : Object.entries(data.cohorts).map(([month, values]) => ({
    name: date(month, { month: "short", year: "numeric" }),
    color: palette[Object.keys(report.cohorts).indexOf(month) % palette.length], values: values.slice(-days.length),
  }));
  const totals = days.map((_, i) => bands.reduce((sum, m) => sum + m.values[i], 0));
  const total = totals.at(-1);
  $("#growth-title").textContent = split ? "App and test code over time" : "When were today’s lines last edited?";
  if (file) {
    $("#growth-title").textContent = currentFile.path;
    const peakDate = report.files.dates[currentFile.totals.indexOf(currentFile.peak)];
    $("#age").innerHTML = `<b>${number(total)}</b> lines today. The highest weekly snapshot was <b>${number(currentFile.peak)}</b> lines on <b>${date(peakDate, {dateStyle:"medium"})}</b>.`;
    $("#months").innerHTML = key(bands.filter(m => m.values.some(Boolean)));
  } else if (split) {
    const [app, tests] = bands.map(m => m.values.at(-1));
    $("#age").innerHTML = `<b>${number(app)}</b> app lines and <b>${number(tests)}</b> test lines at this commit. Tests account for <b>${share(tests, total)}</b> of the two combined.`;
    $("#months").innerHTML = key(bands);
  } else {
    const biggest = bands.reduce((a, b) => a.values.at(-1) >= b.values.at(-1) ? a : b);
    $("#age").innerHTML = `Hercules estimates that <b>${share(biggest.values.at(-1), total)}</b> of current lines were last edited in <b>${biggest.name}</b>. Each band tracks one month’s lines over time.`;
    $("#months").innerHTML = key(bands.filter(m => m.values.some(Boolean)).map(m => ({
      ...m, name: m.name.replace(" 20", " ’"),
    })));
  }
  $("#scope-note").textContent = scope === "repo" ? "All tracked text, including docs, tooling and configuration."
    : "App includes server, web, shared packages and historical tvOS sources. Tests include helpers, mocks and fixture code. Docs, tooling and config are excluded.";
  if (file) $("#scope-note").textContent = "Each color tracks lines last edited in one month. Weekly samples use the week’s end date, including the partial week. GPT markers indicate release weeks.";
  const scale = n => {
    const step = file ? 4 * Math.max(1, 10 ** Math.floor(Math.log10(n / 4))) : 4000;
    return Math.max(step, Math.ceil(n / step) * step);
  };
  const thousands = n => file ? number(n) : n ? n / 1000 + "k" : "0";

  plot("#growth", 258, labels, 0, scale(Math.max(...totals)), thousands, (x, y, step, lines) => {
    let top = days.map(() => 0);
    const layers = bands.map(m => {
      top = top.map((v, i) => v + m.values[i]);
      const edge = top.map((v, i) => v === top[i - 1] ? "" : `H${x(i)}V${y(v)}`);
      return `<path fill="${m.color}" d="M${x(0)} ${y(0)}${edge.join("")}H${x(days.length)}V${y(0)}Z"/>`;
    });
    // Draw cumulative heights back to front, then label the biggest jump.
    const area = layers.reverse().join("") + lines;
    const jumps = totals.map((v, i) => i ? v - totals[i - 1] : 0);
    const jump = Math.max(...jumps);
    if (file || !jump || x(days.length) < 500) return area;
    const i = jumps.indexOf(jump);
    const dir = i > days.length / 2 ? -1 : 1;
    const mid = y(totals[i] - jump / 2);
    return area + `<path stroke="#234b4b" d="M${x(i)} ${mid}h${dir * 26}"/>
      <circle cx="${x(i)}" cy="${mid}" r="4" fill="#234b4b" stroke="white"/>
      <text x="${x(i) + dir * 32}" y="${mid + 4}" text-anchor="${dir < 0 ? "end" : "start"}"
        stroke="white" stroke-width="4" paint-order="stroke" style="fill:#193b3c;font-weight:600">${labels[i]} · +${number(jump)} net lines</text>`;
  }, i => [days[i].date + "   ·   " + number(totals[i]), ...bands.filter(m => split || m.values[i])
    .map(m => m.name + "    " + number(m.values[i]) + (split ? " · " + share(m.values[i], totals[i]) : ""))].join("\n"), events);

  if (file) return;
  const edits = d => d.removed + d.changed;
  const changes = split ? bands : [{ changes: days, name: "" }];
  const bars = days.map((d, i) => {
    const parts = changes.map(m => m.changes[i]);
    const added = parts.reduce((n, part) => n + part.added, 0);
    const edited = parts.reduce((n, part) => n + edits(part), 0);
    return { date: d.date, parts, added, edited, volume: added + edited };
  });
  const peak = bars.reduce((a, b) => a.volume > b.volume ? a : b);
  const when = date(peak.date, {dateStyle:"medium"});
  $("#churn-key").innerHTML = split ? key(bands) : key([
    { name: "Added", color: "#16867f" }, { name: "Removed or modified", color: "#d36a47" },
  ]);
  $("#peak").innerHTML = split
    ? `On the busiest day, <b>${when}</b>, additions included <b>${number(peak.parts[0].added)}</b> app lines and <b>${number(peak.parts[1].added)}</b> test lines. Deletions and edits appear below zero.`
    : `Busiest day in view was <b>${when}</b> with <b>${number(peak.added)}</b> additions, ${number(peak.parts[0].removed)} deletions and ${number(peak.parts[0].changed)} modifications.`;
  const limit = scale(Math.max(...bars.map(d => Math.max(d.added, d.edited))));
  plot("#churn", 190, labels, -limit, limit, n => thousands(Math.abs(n)), (x, y, step, lines) =>
    lines + bars.map(({ parts }, i) => {
      let up = 0, down = 0;
      const rect = (high, low, color) => `<rect x="${x(i)}" y="${y(high)}" width="${Math.max(1, step * .88)}" height="${y(low) - y(high)}" fill="${color}"/>`;
      return parts.map((part, j) => {
        const color = changes[j].color;
        const block = rect(up + part.added, up, color ?? "#16867f") +
          rect(down, down - edits(part), color ?? "#d36a47");
        up += part.added;
        down -= edits(part);
        return block;
      }).join("");
    }).join(""),
    i => [bars[i].date, ...bars[i].parts.map((d, j) =>
      `${changes[j].name}
Added   ${number(d.added)}
Removed   ${number(d.removed)}
Modified   ${number(d.changed)}`.trim())].join("\n"), events);
}

function survival() {
  const split = scope === "split";
  const series = split
    ? groups.map(group => ({ ...group, points: report[group.key].survival }))
    : [{ name: "", color: "#16867f", points: selected().survival }];
  if (series.some(s => !s.points.length)) {
    $("#odds").textContent = "More history is needed to estimate survival.";
    $("#curve").replaceChildren();
    return;
  }
  // Compare only ages observed in both groups. Tests arrived after the app.
  const last = Math.min(...series.map(s => s.points.at(-1)[0]));
  const ages = Array.from({ length: last + 1 }, (_, i) => i);
  const estimate = (s, age) => percent(s.points.findLast(([day]) => day <= age)[1]);
  const summary = series.map(s => {
    const rates = [30, 90, 180].filter(d => d <= last).map(d => estimate(s, d) + " at " + d + "d");
    return { ...s, name: [s.name, ...rates].filter(Boolean).join(" · ") };
  });
  $("#odds").innerHTML = split ? key(summary) : summary[0].name;
  plot("#curve", 235, ages.map(i => i + "d"), 0, 1, v => v * 100 + "%", (x, y) =>
    series.map(s => {
      const steps = s.points.filter(([day]) => day <= last).map(([day, v]) => `H${x(day)}V${y(v)}`);
      const line = `M${x(0)} ${y(1)}` + steps.join("") + `H${x(ages.length)}`;
      const fill = split ? "" : `<path d="${line}V${y(0)}H${x(0)}Z" fill="#e1f3ef"/>`;
      return fill + `<path d="${line}" stroke="${s.color}" stroke-width="2" fill="none"/>`;
    }).join(""),
    i => ["Day " + i, ...series.map(s => (s.name + "   " + estimate(s, i)).trim())].join("\n"));
}

function render() {
  $("#meta").textContent = `${number(report.commits)} commits · ${report.sha.slice(0, 7)}`;
  const file = scope === "file";
  $("#daily").hidden = $(".grid").hidden = file;
  $("#file-list").hidden = !file;
  for (const b of document.querySelectorAll("#scope button")) {
    b.setAttribute("aria-pressed", String(b.dataset.scope === scope));
  }
  timeline();
  if (file) return fileList();
  survival();
  $("#pairs").replaceChildren();
  const pairs = selected().pairs;
  $("#pair-caption").textContent = (scope === "split" ? "Whole repo · " : "") + "Shared commits across the full history, ranked by count.";
  for (const [n, a, b] of pairs.slice(0, 6)) {
    const item = document.createElement("div");
    item.innerHTML = '<div class="pair"><code></code><b></b></div><div class="bar"><div></div></div>';
    item.querySelector("code").textContent = a + " ↔ " + b;
    item.querySelector("b").textContent = number(n);
    item.querySelector(".bar div").style.width = (100 * n / pairs[0][0]) + "%";
    $("#pairs").append(item);
  }
}

for (const button of document.querySelectorAll("nav button")) {
  button.onclick = () => {
    for (const b of button.parentElement.querySelectorAll("button")) b.setAttribute("aria-pressed", String(b === button));
    if (button.dataset.scope) {
      scope = button.dataset.scope;
      $("#missing").hidden = true;
      history.replaceState(null, "", scope === "file" ? "#file=" + encodeURIComponent(currentFile.path) : location.pathname);
      render();
    } else {
      range = Number(button.dataset.days);
      timeline();
    }
  };
}
function chooseFile() {
  const path = new URLSearchParams(location.hash.slice(1)).get("file");
  $("#scope [data-scope=file]").disabled = !files.length;
  const match = files.find(f => f.path === (path || currentFile?.path));
  currentFile = match ?? files[0];
  $("#missing").hidden = !path || !!match;
  if (path && !match) $("#missing").textContent = `No file history for ${path} at this commit.`;
  if (path) scope = match ? "file" : "split";
}
window.onhashchange = () => {
  if (["#application", "#architecture", "#acceptance"].includes(location.hash)) return;
  if (!report) return;
  if (!location.hash) scope = "split";
  chooseFile();
  render();
  $("#scope").scrollIntoView();
};
$("#releases").onchange = timeline;
window.onresize = () => { if (report) render(); };

const applicationMetrics = {
  rpcMethods: "RPC declarations", rpcRepoRefs: "RPC ctx.repo uses", workerKinds: "Worker job kinds",
  storeConsumers: "store-ports importers", repoConsumers: "BooksRepo importers",
  rpcCycle: "Largest RPC cycle", workerCycle: "Largest worker cycle",
  cyclicModules: "Modules in cycles", runtimeCyclicModules: "Modules in runtime cycles",
  appLines: "App lines", testLines: "Test lines",
};

function applicationHistory(data, audits) {
  const points = data.map(({commit:[sha,day,title,tree]}, i) =>
    ({i,sha,day,title,tree,score:audits[tree]?.application}));
  const byCommit = new Map(points.map(p => [p.sha,p]));
  let latest;
  for (const point of points) {
    const score = point.score;
    if (!score) continue;
    const {baseline,version,phases} = score;
    // Only the exact baseline may display a later report's reference values, never its proof.
    const base = byCommit.get(baseline.commit);
    if (base && !base.score && base.tree === baseline.tree) base.reference ??= point;
    const prior = latest?.score;
    if (prior && prior.version === version && prior.baseline.commit === baseline.commit &&
        prior.baseline.tree === baseline.tree) point.previous = latest;
    else if (prior) point.boundary = true;
    latest = point;
    point.phases = phases.map(phase => {
      const passed = phase.checks.filter(c => c.state === "passed").length;
      const failed = phase.checks.filter(c => c.state === "failed").length;
      const total = phase.checks.length;
      const state = failed ? "failed" : total && passed === total ? "passed" : "open";
      return {...phase,passed,failed,total,state};
    });
    point.proven = point.phases.filter(p => p.state === "passed").length;
    const sum = key => point.phases.reduce((n,p) => n + p[key], 0);
    point.passed = sum("passed");
    point.failed = sum("failed");
    point.total = sum("total");
  }
  return {points,latest};
}

function applicationView(data, audits, select, el) {
  const {points,latest} = applicationHistory(data, audits);
  const short = p => p.sha.slice(0,8);
  const signed = n => (n > 0 ? "+" : "") + number(n);
  const strip = $("#app-runs"), recent = $("#app-recent"), tip = $("#app-tip");
  $("#app-history").hidden = !latest;
  tip.onclick = () => select(points.length - 1);
  strip.replaceChildren();
  const markers = [];
  if (latest) {
    recent.textContent = "Latest report · " + short(latest);
    recent.onclick = () => select(latest.i);
    const first = points.findIndex(p => p.reference || p.score);
    for (let i = first; i < points.length; i++) {
      const p = points[i];
      if (!p.score && !p.reference) {
        const start = i;
        while (i+1 < points.length && !points[i+1].score && !points[i+1].reference) i++;
        const gap = el("span",number(i-start+1)+" unmeasured");
        gap.className = "gap";
        gap.title = short(p)+" to "+short(points[i]);
        strip.append(gap);
        markers.push({node:gap,start,end:i});
        continue;
      }
      if (p.boundary) {
        const label = el("span","Contract change");
        label.className = "boundary";
        label.append(el("code",p.score.version));
        strip.append(label);
      }
      const label = p.score ? p.passed+"/"+p.total+" passed" : "Baseline";
      const button = el("button",label);
      if (p.score) {
        const bar = el("i","");
        bar.style.setProperty("--progress",percent(p.passed / (p.total || 1)));
        button.prepend(bar);
      }
      button.append(el("code",short(p)));
      button.title = p.day+" · "+p.title;
      button.setAttribute("aria-label",short(p)+" · "+(p.score ? label : "Baseline, unmeasured")+" · "+button.title);
      button.onclick = () => select(p.i);
      strip.append(button);
      markers.push({node:button,start:i,end:i});
    }
  }

  function showPhases(point) {
    const host = $("#app-phases");
    const expanded = new Set([...host.querySelectorAll("details[open]")].map(n => n.dataset.id));
    const prior = new Map(point.previous?.phases.flatMap(p => p.checks.map(c => [c.id,c.state])));
    host.replaceChildren();
    for (const phase of point.phases) {
      const item = el("details","");
      item.dataset.id = phase.id;
      item.open = expanded.has(phase.id);
      const heading = el("summary","");
      const name = el("b",phase.title);
      name.prepend(el("code",phase.id));
      const state = el("span",phase.state === "passed" ? "Proven" :
        phase.failed ? phase.failed+" failed" : (phase.total-phase.passed)+" open");
      state.className = phase.state;
      heading.append(name,el("small",phase.passed+"/"+phase.total+" passed"),state);
      const checks = el("ul","");
      for (const check of phase.checks) {
        const row = el("li","");
        const before = prior.get(check.id);
        const status = el("span",(before && before !== check.state ? before+" → " : "")+check.state);
        status.className = check.state;
        row.append(status,el("b",check.id+" · "+check.label),el("p",check.detail));
        const proofs = Object.entries(check.proofs || {});
        if (proofs.length) {
          const evidence = el("details","");
          evidence.dataset.id = check.id;
          evidence.open = expanded.has(check.id);
          const passed = proofs.filter(([,state]) => state === "passed").length;
          evidence.append(el("summary",passed+"/"+proofs.length+" proofs passed"));
          for (const [key,result] of proofs) evidence.append(el("code",result+" · "+key));
          row.append(evidence);
        }
        checks.append(row);
      }
      item.append(heading,checks);
      host.append(item);
    }
  }

  function showMetrics({score,previous,reference}) {
    const {baseline} = score || reference.score;
    const table = $("#app-table"), note = $("#app-comparison");
    table.replaceChildren();
    table.createCaption().textContent = score ? "Structure · baseline "+baseline.commit.slice(0,8) : "Baseline reference only";
    const header = table.createTHead().insertRow();
    const columns = score ? ["Metric","Base","Selected","vs base"] : ["Metric","Baseline"];
    if (previous) columns.push("vs prev");
    for (const name of columns) {
      const th = el("th",name);
      th.scope = "col";
      header.append(th);
    }
    const body = table.createTBody();
    for (const [key,label] of Object.entries(applicationMetrics)) {
      const row = body.insertRow(), name = el("th",label);
      name.scope = "row";
      row.append(name);
      row.insertCell().textContent = number(baseline.metrics[key]);
      if (!score) continue;
      const current = row.insertCell();
      current.className = "current";
      current.textContent = number(score.metrics[key]);
      for (const ref of previous ? [baseline,previous.score] : [baseline]) {
        const delta = score.metrics[key]-ref.metrics[key];
        const cell = row.insertCell();
        cell.textContent = signed(delta);
        if (!delta) cell.className = "unchanged";
      }
    }
    note.textContent = reference ? "Recorded by "+short(reference)+". No checks were graded here." :
      previous ? "Previous report: "+short(previous)+" · same contract and baseline." :
      "First report for this contract and baseline.";
  }

  return i => {
    const point = points[i], {score,reference,previous} = point;
    const revision = $("#app-revision"), summary = $("#app-summary");
    revision.textContent = (point === latest ? "Latest report" : i === points.length-1 ? "Latest commit" : "Selected")+
      " · "+short(point)+" · "+date(point.day);
    revision.title = point.title;
    recent.hidden = !latest || point === latest;
    tip.hidden = i === points.length-1 || latest === points.at(-1);
    if (i < markers[0]?.start) strip.scrollLeft = 0;
    for (const {node,start,end} of markers) {
      const active = start <= i && i <= end;
      node.setAttribute(node.className === "gap" ? "aria-current" : "aria-pressed",String(active));
      if (active) strip.scrollLeft = node.offsetLeft - (strip.clientWidth-node.offsetWidth)/2;
    }
    $("#app-contract").textContent = score ? "Contract "+score.version : "";
    $("#app-body").hidden = !score && !reference;
    $("#app-proof").hidden = !score;
    if (score || reference) showMetrics(point);
    if (!score) {
      summary.textContent = "Unmeasured. "+(reference ? "This commit is the baseline, not a scored report." :
        latest ? "Select a report below to inspect its proof." : "No application reports in this history yet.");
      return;
    }
    const phases = el("b"," phases proven · "+(point.phases.length-point.proven)+" remaining");
    phases.prepend(el("strong",point.proven+"/"+point.phases.length));
    summary.replaceChildren(phases,el("span",point.passed+"/"+point.total+" checks passed · "+
      (point.total-point.passed-point.failed)+" open · "+point.failed+" failed"));
    if (previous) summary.append(el("small",signed(point.passed-previous.passed)+" passed vs "+short(previous)));
    if (score.scopeGuard !== "passed") {
      const warning = el("b","API and job inventory guard: "+(score.scopeGuard || "not recorded"));
      warning.className = "guard-warning";
      summary.append(warning);
    }
    showPhases(point);
  };
}

function acceptanceView(matrix, data, select) {
  const { contracts, runs } = matrix;
  const grid = $("#acceptance-grid"), filter = $("#accept-filter");
  const buttons = $("#run-history");
  const samples = data.flatMap(({commit:[sha,,,tree]},i) =>
    runs[tree] ? [{...runs[tree],i,sha:sha.slice(0,8)}] : []);
  const states = ["proven","partial","failed","missing"];
  const colors = ["#188473","#dfa745","#bc4837","#ced6d6"];
  const labels = ["Proven","Proof pending","Failed","Missing"];
  const el = (tag,text) => {
    const node = document.createElement(tag);
    node.textContent = text;
    return node;
  };
  const audits = matrix.audits || {};
  const showApplication = applicationView(data, audits, select, el);
  const auditRuns = $("#audit-runs");
  auditRuns.replaceChildren();
  data.forEach(({commit:[sha,,,tree]},i) => {
    const a = audits[tree];
    if (!a) return;
    const b = el("button",sha.slice(0,8)+" · "+a.rows.filter(r=>r.pass).length+"/"+a.rows.length);
    b.title = a.measured+" · checks "+a.contract;
    b.dataset.index = i;
    b.onclick = () => select(i);
    auditRuns.append(b);
  });
  function showJourneys(rows) {
    const host = $("#local-journeys");
    host.replaceChildren();
    if (!rows?.length) {
      host.textContent = "Local lifecycle journeys: not measured for this commit.";
      return;
    }
    const table = el("table","");
    const states = rows.flatMap(row => Object.values(row.states));
    const excluded = states.filter(s => s === "inapplicable").length;
    table.createCaption().textContent = "Local lifecycle journeys · "+
      states.filter(s => s === "passed").length+" / "+(states.length-excluded)+" applicable passed"+
      (excluded ? " · "+excluded+" not applicable" : " · Additional recovery coverage not measured");
    const header = table.createTHead().insertRow();
    const families = Object.keys(rows[0].states);
    for (const name of ["Scenario",...families]) {
      const th = el("th",name[0].toUpperCase()+name.slice(1));
      th.scope = "col";
      header.append(th);
    }
    const body = table.createTBody();
    for (const row of rows) {
      const tr = body.insertRow();
      const th = el("th",row.label);
      th.scope = "row";
      th.title = row.scenario;
      tr.append(th);
      for (const family of families) {
        const cell = tr.insertCell();
        const state = row.states[family];
        cell.className = state;
        cell.textContent = state === "passed" ? "Pass" : state === "failed" ? "Fail" :
          state === "inapplicable" ? "N/A" : "Missing";
        if (state === "inapplicable") cell.title = row.reasons[family];
      }
    }
    host.append(table,el("small","Real worker, local test services. These are not Cyprus results."));
    for (const row of rows) for (const [family, reason] of Object.entries(row.reasons || {})) {
      host.append(el("div",row.label+" · "+family+" · N/A: "+reason));
    }
  }
  function audit([sha,,,tree], index) {
    const a = audits[tree], grid = $("#audit-grid");
    showJourneys(a?.journeys);
    grid.replaceChildren();
    for (const b of auditRuns.children) b.setAttribute("aria-pressed",String(+b.dataset.index===index));
    $("#audit-summary").textContent = sha.slice(0,8)+" · "+(!a ? "Not measured. No result inferred." :
      a.rows.filter(r=>r.pass).length+" / "+a.rows.length+" checks passed · "+
      a.rows.filter(r=>r.pass===false).length+" failed · "+a.rows.filter(r=>r.pass===null).length+" missing · "+
      (a.rows.some(r=>r.id==="CT01") ? "" : "Controller traces not measured · ")+number(a.sizes.app)+
      " app lines ("+(a.sizes.app-83421).toLocaleString("en-US",{signDisplay:"always"})+
      " vs baseline) · "+number(a.sizes.tests)+" test lines");
    for (const row of a?.rows || []) {
      const item = el("details","");
      const label = row.label.replace("use the album item workflow","use the same dispatcher as the album");
      const title = el("summary",(row.pass===null ? "Missing" : row.pass ? "Pass" : "Fail")+" · "+row.id+" · "+label);
      title.style.color = row.pass===null ? "#666" : row.pass ? "#14665d" : "#a03927";
      item.append(title,el("pre",row.detail));
      grid.append(item);
    }
  }
  buttons.replaceChildren();
  for (const sample of samples) {
    const counts = states.map(state => sample.status.filter(s => s === state).length);
    const b = el("button",sample.sha);
    const bar = el("i","");
    counts.forEach((count,k) => {
      const segment = el("span","");
      segment.style.flex = count;
      segment.style.background = colors[k];
      bar.append(segment);
    });
    b.append(bar,el("span",counts[0]+" proven"));
    b.title = data[sample.i].commit[2]+" · "+sample.measured;
    b.onclick = () => select(sample.i);
    buttons.append(b);
  }
  function show(i) {
    showApplication(i);
    audit(data[i].commit,i);
    const pos = samples.findIndex(s => s.i===i), run = samples[pos];
    const previous = samples[pos-1];
    const expanded = new Set([...grid.querySelectorAll("details[open]")].map(n=>n.dataset.id));
    grid.replaceChildren();
    filter.disabled = !run;
    [...buttons.children].forEach((b,j) => b.setAttribute("aria-pressed",String(pos===j)));
    const summary = $("#accept-summary"), caption = $("#accept-caption");
    if (!run) {
      summary.textContent = data[i].commit[0].slice(0,8)+" · Not measured. No result inferred.";
      caption.textContent = samples.length ? "Select a measured commit above." : "No measured commits yet.";
      return;
    }
    const rows = contracts[run.contract], unique = new Set(rows.flatMap(r => [...r.checks,...r.proof]));
    const proven = run.status.filter(s=>s==="proven").length;
    const bad = Object.keys(run.exceptions).length;
    summary.textContent = run.sha+" · "+proven+" / "+rows.length+" behaviors verified · "+
      (unique.size-bad)+" / "+unique.size+" individual checks passed";
    const changed = run.status.filter((s,k)=>previous && s!==previous.status[k]).length;
    caption.textContent = previous ? changed+" requirement statuses changed since "+previous.sha+
      (previous.contract===run.contract ? "." : ". The contract changed too.") : "First measured commit.";
    rows.forEach((r,k) => {
      const status = run.status[k], prior = previous?.status[k], delta = prior && status!==prior;
      if (!(filter.value==="all" || filter.value===status || filter.value==="changed" && delta ||
          filter.value==="issues" && ["failed","missing"].includes(status))) return;
      const item = el("details","");
      item.dataset.id = r.id;
      item.open = expanded.has(r.id);
      const heading = el("summary","");
      const name = s => labels[states.indexOf(s)];
      const label = el("span",(delta ? name(prior)+" → " : "")+name(status));
      label.className = status;
      heading.append(el("b",r.id+" · "+r.title), label);
      item.append(heading,el("p",r.requirement));
      if (r.remaining) item.append(el("p","Still to prove: "+r.remaining));
      for (const key of [...r.checks,...r.proof]) {
        const outcome = run.exceptions[key] || "passed";
        const line = el("code",outcome+" · "+(r.proof.includes(key) ? "replacement · " : "")+key.replace("#"," · "));
        line.className = outcome;
        item.append(line);
      }
      grid.append(item);
    });
    if (!grid.children.length) grid.append(el("p","No requirements match this filter."));
    if (buttons.children[pos]) buttons.scrollLeft = buttons.children[pos].offsetLeft-buttons.offsetLeft;
  }
  return show;
}

function renderArchitecture(report, matrix) {
  $("#application").hidden = $("#app-link").hidden = !report;
  if (!report) {
    $("#architecture").hidden = true;
    $("#arch-link").hidden = true;
    return;
  }
  $("#arch-link").hidden = false;
  $("#architecture").hidden = false;
  const { names, links, data } = report;
  const slider = $("#revision-range");
  const saved = data.findIndex(d => d.commit[0] === slider.dataset.pinned);
  slider.max = data.length - 1;
  slider.value = saved < 0 ? slider.max : saved;
  const edges = new Set(), cycles = new Set();
  for (const d of data) {
    d.added.forEach(k => edges.add(k));
    d.gone.forEach(k => edges.delete(k));
    d.entered.forEach(k => cycles.add(k));
    d.left.forEach(k => cycles.delete(k));
    d.metrics = [d.loc.reduce((a,b) => a+b), edges.size, cycles.size];
  }
  const labels = ["Backend lines", "Cross-area links", "Files in cycles"];
  const plots = labels.map((_, k) => {
    const series = data.map(d => d.metrics[k]);
    const lo = Math.min(...series), scale = Math.max(1, Math.max(...series) - lo);
    return series.map((v,j) => j + "," + (48 - 44*(v-lo)/scale)).join(" ");
  });
  const signed = n => (n > 0 ? "+" : "") + number(n);
  const last = data.length - 1;
  $("#first-date").textContent = date(data[0].commit[1]);
  $("#last-date").textContent = date(data[last].commit[1]);
  let mode = 0, pair = null;
  const showAcceptance = acceptanceView(matrix, data, index => { slider.value = index; draw(); });
  $("#accept-filter").onchange = () => showAcceptance(Number(slider.value));
  function draw() {
    const i = Number(slider.value), d = data[i], [sha, day, title] = d.commit;
    slider.dataset.pinned = i === last ? "" : sha;
    showAcceptance(i);
    $("#revision").textContent = date(day) + " · " + sha.slice(0,8) + " · " + title;
    $("#position").textContent = (i+1) + " / " + data.length;
    $("#earlier").disabled = !i;
    $("#later").disabled = $("#latest").disabled = i === last;
    $("#trends").replaceChildren(...labels.map((label,k) => {
      const b = document.createElement("button");
      const delta = d.metrics[k] - (data[i-1] || d).metrics[k];
      b.setAttribute("aria-pressed", String(!pair && mode === k));
      b.innerHTML = label + "<strong>" + number(d.metrics[k]) + "</strong>" +
        (i ? signed(delta) + " this commit" : "Baseline") +
        '<svg viewBox="0 0 '+Math.max(last,1)+' 52" preserveAspectRatio="none" aria-hidden="true">' +
        '<polyline fill="none" stroke="#188473" stroke-width="2" vector-effect="non-scaling-stroke" points="'+plots[k]+'"/>' +
        '<path stroke="#be601c" stroke-width="3" vector-effect="non-scaling-stroke" d="M'+i+' 0V52"/></svg>';
      b.onclick = () => { mode=k; pair=null; draw(); };
      return b;
    }));
    edges.clear(); cycles.clear();
    for (const step of data.slice(0,i+1)) {
      step.added.forEach(k => edges.add(k));
      step.gone.forEach(k => edges.delete(k));
      step.entered.forEach(k => cycles.add(k));
      step.left.forEach(k => cycles.delete(k));
    }
    const matrix = names.map(() => names.map(() => []));
    for (const k of edges) matrix[links[k][0]][links[k][1]].push(k);
    const grid = $("#matrix");
    grid.replaceChildren();
    const caption = s => {
      const el = document.createElement("span");
      el.textContent = s;
      grid.append(el);
    };
    caption("From"); names.forEach(caption);
    names.forEach((name,a) => {
      caption(name);
      names.forEach((dest,b) => {
        const cell = document.createElement("button"), n = matrix[a][b].length;
        cell.textContent = n || (a===b ? "·" : "");
        cell.disabled = !n;
        cell.title = name + " imports " + dest + ": " + n;
        cell.setAttribute("aria-pressed", String(pair?.[0]===a && pair[1]===b));
        const color = matrix[b][a].length ? "237,174,75" : "57,178,160";
        cell.style.background = n ? "rgba("+color+","+(0.14+Math.min(.6,Math.sqrt(n)/15))+")" : "#edf1ef";
        cell.onclick = () => { pair=[a,b]; draw(); };
        grid.append(cell);
      });
    });
    const link = k => links[k].slice(2).join(" → ");
    let heading, info, rows;
    if (pair) {
      const [a,b] = pair;
      heading = names[a] + " → " + names[b];
      info = matrix[a][b].length + " links · " + matrix[b][a].length + " in reverse";
      rows = matrix[a][b].map(link).sort();
    } else if (mode === 0) {
      heading = i ? "Changed files" : "Baseline by area";
      info = number(d.metrics[0]-55000) + " lines relative to the 55k target";
      rows = i ? d.changes.map(([file,n]) => signed(n)+"  "+file) : names.map((name,k) => name+" "+number(d.loc[k]));
    } else if (mode === 1) {
      heading = i ? "Changed links" : "Baseline links";
      info = d.added.length+" added · "+d.gone.length+" removed";
      rows = [...d.gone.map(k => "− "+link(k)), ...d.added.map(k => "+ "+link(k))];
    } else {
      heading = "Files in import cycles";
      info = d.entered.length+" entered · "+d.left.length+" left";
      rows = [...d.left.map(f => "− "+f), ...cycles];
    }
    $("#group-title").textContent = heading;
    $("#group-info").textContent = info;
    if (!rows.length) rows.push(mode===2 && !pair ? "No cycles detected." : "No changes here. Select a matrix cell to explore imports.");
    $("#arch-list").replaceChildren(...rows.map(s => {
      const row = document.createElement("code");
      row.textContent = s;
      return row;
    }));
    $("#arch-list").scrollTop = 0;
  }
  slider.oninput = draw;
  $("#earlier").onclick = () => { slider.stepDown(); draw(); };
  $("#later").onclick = () => { slider.stepUp(); draw(); };
  $("#latest").onclick = () => { slider.value = last; draw(); };
  draw();
}

async function refresh() {
  const status = $("#status");
  try {
    const response = await fetch("/data.json", { headers: report ? { "X-History-Revision": report.version || report.sha } : {} });
    const data = await response.json();
    if (data.report) {
      const initial = !report;
      report = data.report;
      // The commit strips use layout widths to bring the selected report into view.
      $("main").hidden = false;
      renderArchitecture(report.architecture, report.matrix || {contracts:{},runs:{}});
      files = indexFiles(report.files).sort((a, b) => b.drop - a.drop);
      chooseFile();
      render();
      if (initial && ["#application","#architecture","#acceptance"].includes(location.hash)) $(location.hash).scrollIntoView();
    }
    status.textContent = data.status;
    status.classList.toggle("live", data.status === "Watching main");
  } catch (error) {
    status.textContent = "Disconnected · retrying";
    status.classList.remove("live");
    console.error(error);
  }
  setTimeout(refresh, 5000);
}
refresh();
