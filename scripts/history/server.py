#!/usr/bin/env -S uv run --python 3.11 --script
# /// script
# requires-python = ">=3.11,<3.13"
# dependencies = [
#   "numpy==1.26.4", "scipy==1.13.1", "pandas==2.2.3", "protobuf==3.20.3",
#   "pyyaml==6.0.4", "tqdm==4.70.1", "lifelines==0.30.0", "matplotlib==3.9.4",
# ]
# ///
"""Local, read-only history dashboard. Run from a full Podible checkout."""

import argparse
import acceptance
import io
import json
import os
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
REVISION = "68bb211faaedeffb53e799ab89e2aa48d8cb0ad3"
TOOLS = Path.home() / ".cache" / "podible-history" / REVISION

# Hercules uses Go regular expressions. Keep tooling, manifests and prose
# in the whole-repository report only. Include Podible's former tvOS targets.
SOURCE = r".*\.(ts|tsx|js|jsx|css|html|sql|swift)"
APP = rf"^((src|web|packages|tvos/PodibleTV)/{SOURCE}|(server|dev)\.ts)$"
TESTS = rf"^(test|tvos/[^/]*Tests)/{SOURCE}$"


def prepare_tools():
    # Use the matching Python package directly. The upstream CLI pins obsolete
    # plotting dependencies, and the Homebrew "hercules" is a different program.
    if not TOOLS.exists():
        TOOLS.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=TOOLS.parent) as tmp:
            subprocess.run(["git", "init", "-q"], cwd=tmp, check=True)
            subprocess.run(["git", "fetch", "--depth=1", "https://github.com/src-d/hercules.git",
                            REVISION], cwd=tmp, check=True)
            subprocess.run(["git", "checkout", "--detach", REVISION], cwd=tmp, check=True)
            subprocess.run(["go", "generate", "./cmd/hercules"], cwd=tmp, check=True)
            subprocess.run(["go", "build", "-o", "hercules", "./cmd/hercules"], cwd=tmp, check=True)
            Path(tmp).rename(TOOLS)
    sys.path.insert(0, str(TOOLS / "python"))


def git(*args):
    return subprocess.check_output(["git", *args], timeout=30).decode().strip()


def analyze(sha):
    # go-git doesn't understand linked worktrees. Pin the exact history even
    # if main advances or the working copy switches branches during a run.
    commits = git("rev-list", "--reverse", sha).splitlines()
    command = [TOOLS / "hercules", "--commits", "-", "--pb", "--burndown"]
    repo = git("rev-parse", "--path-format=absolute", "--git-common-dir")
    history = ("\n".join(commits) + "\n").encode()

    def run(interval, *options):
        args = [*command, "--sampling", str(interval), "--granularity", str(interval)]
        return subprocess.check_output([*args, *options, repo], input=history, timeout=600)

    def daily(*options):
        return summarize(run(1, "--devs", "--couples", *options))

    # Filter during history traversal so deleted and renamed files contribute
    # on the days they existed. Publish all views for the same commit together.
    report = daily()
    report.update(sha=sha, commits=len(commits), app=daily("--whitelist", APP),
                  tests=daily("--whitelist", TESTS))
    # A dense daily matrix per file would take over a gigabyte. Weekly samples
    # retain the final partial week and still follow Hercules' rename detection.
    from labours.readers import ProtobufReader
    reader = ProtobufReader()
    reader.read(io.BytesIO(run(7, "--burndown-files")))
    report["files"] = file_burndown(report["days"], reader.get_files_burndown())
    # launchd starts with the system PATH, without Bun or Homebrew.
    env = os.environ.copy()
    env["PATH"] = os.pathsep.join([env.get("PATH", os.defpath),
                                  str(Path.home() / ".bun/bin"), "/opt/homebrew/bin", "/usr/local/bin"])
    try:
        report["architecture"] = json.loads(subprocess.check_output(
            ["bun", str(HERE / "architecture.cjs"), sha, str(TOOLS / "imports-v1.json")],
            timeout=120, env=env,
        ))
    except (OSError, ValueError, subprocess.SubprocessError):
        # An optional cloc installation should not break the original charts.
        traceback.print_exc()
    return report


def file_burndown(days, matrices):
    dates = [days[min(i + 6, len(days) - 1)]["date"] for i in range(0, len(days), 7)]
    entries = []
    for path, matrix in matrices:
        # Labours returns rows of last-edit weeks and columns of snapshots.
        # Attribute a week spanning two months to the month in which it ends.
        cohorts = {}
        for end, row in zip(dates, matrix, strict=True):
            if not any(row):
                continue
            counts = cohorts.setdefault(end[:7], [0] * len(dates))
            for i, value in enumerate(row):
                counts[i] += int(value)
        entries.append(dict(path=path, cohorts=cohorts))
    return dict(dates=dates, entries=entries)


def summarize(raw):
    from labours.modes.burndown import fit_kaplan_meier
    from labours.readers import ProtobufReader
    from scipy.sparse import triu

    reader = ProtobufReader()
    reader.read(io.BytesIO(raw))
    start = datetime.fromtimestamp(reader.get_header()[0], timezone.utc).date()
    _, matrix = reader.get_project_burndown()
    _, effort = reader.get_devs()

    # Each row is a day of last edit. Each column is an end-of-day snapshot.
    # Group rows only, so short-lived spikes and the final day stay exact.
    cohorts = {}
    days = []
    for i, row in enumerate(matrix):
        date = (start + timedelta(days=i)).isoformat()
        month = date[:7]
        cohorts[month] = cohorts.get(month, 0) + row
        stats = effort.get(i, {}).values()
        days.append(dict(date=date, added=sum(s.Added for s in stats),
                         removed=sum(s.Removed for s in stats),
                         changed=sum(s.Changed for s in stats)))

    fit = fit_kaplan_meier(matrix)
    survival = [] if fit is None else [
        [int(day), float(value)] for day, value in fit.survival_function_.iloc[:, 0].items()
    ]
    names, counts = reader.get_files_coocc()
    pairs = triu(counts, k=1, format="coo")
    ranking = sorted(((int(n), names[a], names[b]) for a, b, n
                      in zip(pairs.row, pairs.col, pairs.data)), reverse=True)
    return dict(days=days, survival=survival,
                cohorts={k: v.tolist() for k, v in cohorts.items()}, pairs=ranking[:10])


def matrix(architecture):
    # Share repeated contract text across the timeline. Never apply today's
    # requirements to a past run, or copy a score onto an unmeasured tree.
    contracts, runs, audits = {}, {}, {}
    for step in architecture["data"]:
        tree = step["commit"][3]
        if tree in runs:
            continue
        try:
            audit = json.loads((acceptance.STORE / (tree + ".architecture.json")).read_text())
            if (audit["tree"] == tree and audit["rows"] and
                    all(row["pass"] is None or type(row["pass"]) is bool for row in audit["rows"])):
                audits[tree] = audit
        except FileNotFoundError:
            pass
        except (KeyError, TypeError, ValueError, OSError):
            traceback.print_exc()
        try:
            record = json.loads((acceptance.STORE / (tree + ".json")).read_text())
            if record["tree"] != tree or [r["id"] for r in record["rows"]] != acceptance.IDS:
                continue
            revision = record["contract"]
            contracts[revision] = [{k: r[k] for k in ("id", "title", "requirement", "remaining", "checks", "proof")}
                                   for r in record["rows"]]
            runs[tree] = dict(contract=revision, measured=record["measured"],
                              status=[r["status"] for r in record["rows"]],
                              exceptions={k: v for r in record["rows"] for k, v in r["states"].items()
                                          if v != "passed"})
        except FileNotFoundError:
            continue
        except (KeyError, TypeError, ValueError, OSError):
            traceback.print_exc()
    return dict(contracts=contracts, runs=runs, audits=audits)


class History:
    report = None
    status = "Starting"
    version = None

    def refresh(self):
        try:
            sha = git("rev-parse", "--verify", "refs/heads/main^{commit}")
            if not self.report or sha != self.report["sha"]:
                self.status = "Analyzing " + sha[:7]
                print(self.status, flush=True)
                report = analyze(sha)
            else:
                report = self.report
            stamp = acceptance.STORE.stat().st_mtime_ns if acceptance.STORE.exists() else 0
            version = f"{sha}:{stamp}"
            if version != self.version and report.get("architecture"):
                report = {**report, "version": version, "matrix": matrix(report["architecture"])}
            self.report = report
            self.version = version
            self.status = "Watching main"
        except Exception:
            self.status = "Analysis failed · retrying"
            traceback.print_exc()

    def poll(self, interval):
        while True:
            self.refresh()
            time.sleep(interval)


class Handler(BaseHTTPRequestHandler):
    def log_request(self, code="-", size="-"):
        if code != 200 or self.path != "/data.json":
            super().log_request(code, size)

    def do_GET(self):
        if self.path == "/data.json":
            content_type = "application/json"
            report = history.report
            # Keep status updates cheap when the tab already has every file.
            if report and self.headers.get("X-History-Revision") == report.get("version", report["sha"]):
                report = None
            body = json.dumps(dict(status=history.status, report=report)).encode()
        elif self.path in ("/", "/charts.js"):
            content_type = "text/html" if self.path == "/" else "text/javascript"
            body = (HERE / ("index.html" if self.path == "/" else "charts.js")).read_bytes()
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--interval", type=int, default=15, help="seconds between local main checks")
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("interval must be positive")
    if git("rev-parse", "--is-shallow-repository") == "true":
        parser.error("a full Git checkout is required")
    history = History()
    with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
        prepare_tools()
        threading.Thread(target=history.poll, args=(args.interval,), daemon=True).start()
        print(f"http://127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()
