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
    const values = source.days.map(day => count += day.added - day.removed);
    return { ...group, values: values.slice(-range), changes: source.days.slice(-range) };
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
  $("main").hidden = false;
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
  if (!report) return;
  if (!location.hash) scope = "split";
  chooseFile();
  render();
  $("#scope").scrollIntoView();
};
$("#releases").onchange = timeline;
window.onresize = () => { if (report) render(); };

async function refresh() {
  const status = $("#status");
  try {
    const response = await fetch("/data.json", { headers: report ? { "X-History-Revision": report.sha } : {} });
    const data = await response.json();
    if (data.report && report?.sha !== data.report.sha) {
      report = data.report;
      files = indexFiles(report.files).sort((a, b) => b.drop - a.drop);
      chooseFile();
      render();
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
