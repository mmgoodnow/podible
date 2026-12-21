const fs = require("fs"),
  path = require("path"),
  exec = require("child_process").execFileSync;
const parser = new Bun.Transpiler({ loader: "ts" });
const jsxParser = new Bun.Transpiler({ loader: "tsx" });
const run = (cmd, args, opts = {}) =>
  exec(cmd, args, { maxBuffer: 150e6, encoding: "utf8", ...opts });
const git = (...args) => run("git", args).trim();
const names = [
  "Worker",
  "Books",
  "Movies",
  "TV",
  "Media",
  "Database",
  "Core",
  "App",
];
function area(f) {
  if (f.startsWith("packages/")) return 6;
  const k = f.split("/")[1].replace(".ts", "");
  return (
    { worker: 0, library: 1, movies: 2, tv: 3, media: 4, db: 5, repo: 5 }[k] ??
    7
  );
}
const cache = process.argv[3];
const blobs = fs.existsSync(cache) ? JSON.parse(fs.readFileSync(cache)) : {};
// Optional measurements from application_series.py, not acceptance evidence.
function structuralMetrics() {
  try {
    const file = path.join(
      require("os").homedir(),
      ".cache/podible-history/application-series-v1.json",
    );
    const { fingerprint, trees } = JSON.parse(fs.readFileSync(file, "utf8"));
    const digest = require("crypto").createHash("sha256").update(Bun.version);
    for (const name of [
      "application.py",
      "consolidation.py",
      "application-metrics.ts",
      "boundaries.ts",
      "../../node_modules/typescript/package.json",
    ])
      digest.update(fs.readFileSync(path.join(__dirname, name)));
    if (digest.digest("hex") !== fingerprint) return {};
    const keys = Object.keys(
      require("./application-contract.json").baseline.metrics,
    );
    return Object.fromEntries(
      Object.entries(trees).filter(
        ([tree, values]) =>
          /^[a-f0-9]{40}$/.test(tree) &&
          values &&
          Object.keys(values).length === keys.length &&
          keys.every((k) => Number.isSafeInteger(values[k]) && values[k] >= 0),
      ),
    );
  } catch {
    return {};
  }
}
function imports(s, ext) {
  return (ext === ".tsx" ? jsxParser : parser)
    .scanImports(s)
    .filter((x) => x.kind === "import-statement")
    .map((x) => x.path);
}
// Tarjan components on individual files, not the coarser display buckets.
function cycleFiles(graph) {
  let index = 0;
  const ids = new Map(),
    low = new Map(),
    active = new Set(),
    stack = [],
    members = [];
  function visit(v) {
    ids.set(v, index);
    low.set(v, index++);
    stack.push(v);
    active.add(v);
    for (const w of graph.get(v)) {
      if (!ids.has(w)) {
        visit(w);
        low.set(v, Math.min(low.get(v), low.get(w)));
      } else if (active.has(w)) low.set(v, Math.min(low.get(v), ids.get(w)));
    }
    if (low.get(v) !== ids.get(v)) return;
    const group = [];
    do {
      const w = stack.pop();
      active.delete(w);
      group.push(w);
    } while (group.at(-1) !== v);
    if (group.length > 1) members.push(...group);
  }
  for (const v of graph.keys()) if (!ids.has(v)) visit(v);
  return members.sort();
}
function build(head) {
  const commits = git(
    "log",
    "--first-parent",
    "--reverse",
    "--format=%H%x09%as%x09%T%x09%ct%x09%s",
    "83b6bde0^.." + head,
  )
    .split("\n")
    .map((l) => {
      const [sha, day, tree, time, ...title] = l.split("\t");
      return {
        commit: [sha, day, title.join(" "), tree],
        committedAt: Number(time),
      };
    });
  let missing = new Map();
  let trees = commits.map(({ commit: [sha] }) => {
    let tree = new Map();
    for (let line of git("ls-tree", "-r", sha, "src", "packages").split("\n")) {
      let [mode, f] = line.split("\t");
      if (!f || !/\.(ts|tsx|sql|css|swift)$/.test(f)) continue;
      let hash = mode.split(" ")[2];
      tree.set(f, hash);
      if (!Object.hasOwn(blobs, hash)) missing.set(hash, path.extname(f));
    }
    return tree;
  });
  if (missing.size) {
    const tmp = fs.mkdtempSync(
      path.join(require("os").tmpdir(), "podible-graph-"),
    );
    try {
      let buf = run("git", ["cat-file", "--batch"], {
          input: [...missing.keys()].join("\n") + "\n",
          encoding: null,
        }),
        pos = 0;
      for (let [hash, ext] of missing) {
        let end = buf.indexOf(10, pos),
          len = +buf.toString("utf8", pos, end).split(" ")[2];
        let s = buf.toString("utf8", end + 1, end + 1 + len);
        pos = end + len + 2;
        fs.writeFileSync(tmp + "/" + hash + ext, s);
        blobs[hash] = { i: ext.startsWith(".ts") ? imports(s, ext) : [], n: 0 };
      }
      let count = JSON.parse(
        run("cloc", [
          "--quiet",
          "--json",
          "--by-file",
          "--skip-uniqueness",
          tmp,
        ]),
      );
      for (let [f, x] of Object.entries(count))
        if (f.includes("/")) blobs[path.basename(f).split(".")[0]].n = x.code;
      const pending = cache + "." + process.pid;
      fs.writeFileSync(pending, JSON.stringify(blobs));
      fs.renameSync(pending, cache);
    } finally {
      fs.rmSync(tmp, { recursive: true });
    }
  }
  const structural = structuralMetrics();
  const links = [],
    ids = new Map();
  let prev = new Set(),
    last = new Map(),
    cycles = new Set();
  let data = trees.map((tree, j) => {
    let loc = names.map(() => 0),
      edges = new Set(),
      changes = [],
      graph = new Map();
    for (let [f, h] of tree) {
      graph.set(f, []);
      let b = blobs[h];
      loc[area(f)] += b.n;
      if (last.get(f) !== h)
        changes.push([f, b.n - (blobs[last.get(f)]?.n || 0)]);
      for (let spec of b.i) {
        let base = spec.startsWith(".")
          ? path.join(path.dirname(f), spec)
          : spec.replace(/^@podible\//, "packages/");
        if (!spec.startsWith(".") && !spec.startsWith("@podible/")) continue;
        base = base.replace(/\.js$/, "");
        let to = [
          base,
          base + ".ts",
          base + ".tsx",
          base + "/index.ts",
          base + "/index.tsx",
        ].find((x) => tree.has(x));
        if (!to) continue;
        graph.get(f).push(to);
        if (area(f) === area(to)) continue;
        let k = f + " " + to;
        if (!ids.has(k)) {
          ids.set(k, links.length);
          links.push([area(f), area(to), f, to]);
        }
        edges.add(ids.get(k));
      }
    }
    for (let [f, h] of last) if (!tree.has(f)) changes.push([f, -blobs[h].n]);
    changes.sort((a, b) => Math.abs(b[1]) - Math.abs(a[1]));
    let added = [...edges].filter((x) => !prev.has(x)),
      gone = [...prev].filter((x) => !edges.has(x));
    prev = edges;
    last = tree;
    const current = new Set(cycleFiles(graph));
    const entered = [...current].filter((f) => !cycles.has(f)),
      left = [...cycles].filter((f) => !current.has(f));
    cycles = current;
    return {
      ...commits[j],
      structural: structural[commits[j].commit[3]],
      loc,
      added,
      gone,
      changes,
      entered,
      left,
    };
  });
  let report = { names, data, links },
    json = JSON.stringify(report);
  process.stdout.write(json);
}
build(process.argv[2]);
