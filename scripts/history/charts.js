const $ = selector => document.querySelector(selector);
const number = n => n.toLocaleString("en-US");
const percent = n => (100 * n).toFixed(1) + "%";
const date = (s, options = { month: "short", day: "numeric" }) =>
  new Date(s).toLocaleDateString("en-US", { ...options, timeZone: "UTC" });
const palette = ["#254957", "#387479", "#50aaa1", "#8bcdc0", "#dfac50", "#e37e54",
  "#bb5260", "#826093", "#5878a9", "#95b4cb", "#b6b772", "#1e877e", "#f4b65c"];
let report, range = 0;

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
  const days = report.days.slice(-range);
  const labels = days.map(d => date(d.date));
  const enabled = $("#releases").checked;
  const events = enabled ? releases.map(r => ({ ...r, index: days.findIndex(d => d.date === r.day) }))
    .filter(r => r.index >= 0) : [];
  $("#release-note").textContent = !enabled ? "" : events.length
    ? "First announcement per version, including previews. Select a label for OpenAI’s post."
    : "No recorded launches in this range.";
  const months = Object.entries(report.cohorts).map(([month, values], i) => ({
    month: date(month, { month: "short", year: "numeric" }),
    color: palette[i % palette.length], values: values.slice(-range),
  }));
  const totals = days.map((_, i) => months.reduce((sum, m) => sum + m.values[i], 0));
  const total = totals.at(-1);
  const biggest = months.reduce((a, b) => a.values.at(-1) >= b.values.at(-1) ? a : b);
  $("#age").innerHTML = `Of <b>${number(total)}</b> text lines at this commit, <b>${percent(biggest.values.at(-1) / total)}</b> were last edited in <b>${biggest.month}</b>. Each band tracks one month’s lines over time.`;
  $("#months").innerHTML = months.filter(m => m.values.some(Boolean)).map(m =>
    `<span style="--ink:${m.color}">${m.month.replace(" 20", " ’")}</span>`).join("");
  const scale = n => Math.max(4000, Math.ceil(n / 4000) * 4000);
  const thousands = n => n ? n / 1000 + "k" : "0";

  plot("#growth", 258, labels, 0, scale(Math.max(...totals)), thousands, (x, y, step, lines) => {
    let top = days.map(() => 0);
    const bands = months.map(m => {
      top = top.map((v, i) => v + m.values[i]);
      const edge = top.map((v, i) => v === top[i - 1] ? "" : `H${x(i)}V${y(v)}`);
      return `<path fill="${m.color}" d="M${x(0)} ${y(0)}${edge.join("")}H${x(days.length)}V${y(0)}Z"/>`;
    });
    // Draw cumulative heights back to front, then label the biggest jump.
    const area = bands.reverse().join("") + lines;
    const jumps = totals.map((v, i) => i ? v - totals[i - 1] : 0);
    const jump = Math.max(...jumps);
    if (!jump || x(days.length) < 500) return area;
    const i = jumps.indexOf(jump);
    const dir = i > days.length / 2 ? -1 : 1;
    const mid = y(totals[i] - jump / 2);
    return area + `<path stroke="#234b4b" d="M${x(i)} ${mid}h${dir * 26}"/>
      <circle cx="${x(i)}" cy="${mid}" r="4" fill="#234b4b" stroke="white"/>
      <text x="${x(i) + dir * 32}" y="${mid + 4}" text-anchor="${dir < 0 ? "end" : "start"}"
        stroke="white" stroke-width="4" paint-order="stroke" style="fill:#193b3c;font-weight:600">${labels[i]} · +${number(jump)} net lines</text>`;
  }, i => [days[i].date + "   ·   " + number(totals[i]), ...months.filter(m => m.values[i])
    .map(m => m.month + "    " + number(m.values[i]))].join("\n"), events);

  const edits = d => d.removed + d.changed;
  const volume = d => d.added + edits(d);
  const peak = days.reduce((a, b) => volume(a) > volume(b) ? a : b);
  $("#peak").innerHTML = `Busiest day in view was <b>${date(peak.date, {dateStyle:"medium"})}</b> with <b>${number(peak.added)}</b> additions, ${number(peak.removed)} deletions and ${number(peak.changed)} modifications.`;
  const limit = scale(Math.max(...days.map(d => Math.max(d.added, edits(d)))));
  plot("#churn", 176, labels, -limit, limit, n => thousands(Math.abs(n)), (x, y, step, lines) =>
    lines + days.map((d, i) => `<rect x="${x(i)}" y="${y(d.added)}" width="${Math.max(1, step * .88)}" height="${y(0) - y(d.added)}" fill="#16867f"/>
      <rect x="${x(i)}" y="${y(0)}" width="${Math.max(1, step * .88)}" height="${y(-edits(d)) - y(0)}" fill="#d36a47"/>`).join(""),
    i => `${days[i].date}\nAdded   ${number(days[i].added)}\nRemoved   ${number(days[i].removed)}\nModified   ${number(days[i].changed)}`, events);
}

function survival() {
  const points = report.survival;
  if (!points.length) {
    $("#odds").textContent = "More history is needed to estimate survival.";
    $("#curve").replaceChildren();
    return;
  }
  const values = Array.from({length: points.at(-1)[0] + 1}, (_, i) => points.findLast(([day]) => day <= i)[1]);
  $("#odds").innerHTML = [30, 90, 180].filter(d => d < values.length)
    .map(d => `<b>${percent(values[d])}</b> at ${d} days`).join(" · ");
  plot("#curve", 235, values.map((_, i) => i + "d"), 0, 1, v => v * 100 + "%", (x, y) => {
    const line = `M${x(0)} ${y(1)}` + points.map(([day, v]) => `H${x(day)}V${y(v)}`).join("") + `H${x(values.length)}`;
    return `<path d="${line}V${y(0)}H${x(0)}Z" fill="#e1f3ef"/><path d="${line}" stroke="#16867f" stroke-width="2" fill="none"/>`;
  }, i => `Day ${i}   ·   ${percent(values[i])}`);
}

function render() {
  $("#meta").textContent = `${number(report.commits)} commits · ${report.sha.slice(0, 7)}`;
  $("main").hidden = false;
  timeline();
  survival();
  $("#pairs").replaceChildren();
  for (const [n, a, b] of report.pairs.slice(0, 6)) {
    const item = document.createElement("div");
    item.innerHTML = '<div class="pair"><code></code><b></b></div><div class="bar"><div></div></div>';
    item.querySelector("code").textContent = a + " ↔ " + b;
    item.querySelector("b").textContent = number(n);
    item.querySelector(".bar div").style.width = (100 * n / report.pairs[0][0]) + "%";
    $("#pairs").append(item);
  }
}

for (const button of document.querySelectorAll("button")) {
  button.onclick = () => {
    range = Number(button.dataset.days);
    for (const b of document.querySelectorAll("button")) b.setAttribute("aria-pressed", String(b === button));
    timeline();
  };
}
$("#releases").onchange = timeline;
window.onresize = () => { if (report) render(); };

async function refresh() {
  const status = $("#status");
  try {
    const response = await fetch("/data.json");
    const data = await response.json();
    if (data.report && report?.sha !== data.report.sha) {
      report = data.report;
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
