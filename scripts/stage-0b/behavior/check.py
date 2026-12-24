"""Validate the Stage 0B scenario matrix or compare a driver's observations with it."""

import argparse
from collections import Counter, defaultdict
from itertools import product
import json
from pathlib import Path
import re
import sys

from cases import ALBUM, CASES, EXCEPTIONS, FORMATS


REQUIREMENTS = Path(__file__).resolve().parents[2] / "history" / "requirements.json"
DATABASES = ("fresh", "converted")
# These side effects are forbidden unless explicitly listed in that step.
ALWAYS = set("add seed activate notify stop detach hide unlink shared-write rehash".split())
OPERATIONS = ALWAYS | set("file-list inspect search reconcile publish prove measure observe".split())
TARGETS_MS = {"movie": 12_000, "tv": 20_000}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def operation(effect):
    require(isinstance(effect, str), f"invalid effect {effect!r}")
    op, _, target = effect.partition(":")
    require(op in OPERATIONS and target.strip(), f"unknown effect {effect!r}")
    return op


def watched(case):
    return ALWAYS | set(case.watch) | {operation(e) for step in case.steps for e in step.effects}


def validate():
    rows = json.loads(REQUIREMENTS.read_text())
    names = {r["id"]: r["title"] for r in rows}
    require(len(rows) == len(names) == 51, "expected 51 distinct product requirements")
    seen = set()
    coverage = defaultdict(set)
    for case in CASES:
        req = case.name.partition(".")[0]
        require(req in names and case.name not in seen, f"unknown or duplicate case {case.name}")
        seen.add(case.name)
        require(case.given.strip() and case.steps and case.formats, f"empty case {case.name}")
        require(len(case.formats) == len(set(case.formats)), f"{case.name} repeats a format")
        coverage[req].update(case.formats)
        require(watched(case) <= OPERATIONS, f"{case.name} watches an unknown effect")
        for step in case.steps:
            require(step.command.strip() and step.facts, f"{case.name} needs input and assertions")
            for before, after in step.order:
                require(step.effects.count(before) == step.effects.count(after) == 1 and before != after,
                        f"{case.name} ordering must refer to two unique expected effects")
    require(EXCEPTIONS.keys() <= names.keys(), "unknown requirement in format exceptions")
    for req in names:
        formats, reason = EXCEPTIONS.get(req, (FORMATS, ""))
        if req in EXCEPTIONS:
            require(reason.strip() and set(formats) < set(FORMATS + ALBUM), f"{req} needs a rationale")
        require((ALBUM[0] in formats) == (req == "F06"), f"{req} has incorrect album scope")
        require(coverage[req] == set(formats), f"{req} expected {formats}, found {sorted(coverage[req])}")
    return names, coverage


def runs():
    for case in CASES:
        for fmt, db in product(case.formats, DATABASES):
            yield (case.name, fmt, db), case


def plan(key, case):
    name, fmt, db = key
    return dict(case=name, format=fmt, database=db, given=case.given,
                steps=[dict(command=s.command, observe=sorted(s.facts)) for s in case.steps],
                measureMs=name in ("S02.push", "S02.rss") or name.startswith("O04.ready-"))


def compare(case, actual):
    """A checkpoint observes effects since the preceding checkpoint and the state at its end."""
    require(isinstance(actual, list) and len(actual) == len(case.steps), "missing or extra checkpoint")
    watch = watched(case)
    for n, (step, got) in enumerate(zip(case.steps, actual), 1):
        require(type(got) is dict and set(got) == {"facts", "effects"}, f"invalid checkpoint {n}")
        facts, effects = got["facts"], got["effects"]
        require(type(facts) is dict and set(facts) == set(step.facts), f"wrong fields at checkpoint {n}")
        for field, value in step.facts.items():
            # Canonical JSON distinguishes false, zero, null and an absent observation.
            require(json.dumps(facts[field], sort_keys=True, allow_nan=False) == json.dumps(value, sort_keys=True),
                    f"checkpoint {n} disagrees on {field}")
        require(type(effects) is list, f"missing operations at checkpoint {n}")
        found = Counter(e for e in effects if operation(e) in watch)
        require(found == Counter(step.effects), f"unexpected, duplicate or missing operation at checkpoint {n}")
        for before, after in step.order:
            require(effects.index(before) < effects.index(after),
                    f"checkpoint {n} needs {before} before {after}")


def unique_dict(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON member")
    return result


def replay(records, tree=None):
    pending = dict(runs())
    timings = defaultdict(list)
    for line, text in enumerate(records, 1):
        record = json.loads(text, object_pairs_hook=unique_dict)
        require(type(record) is dict, f"line {line} must be an object")
        key = tuple(record.get(k) for k in ("case", "format", "database"))
        require(all(type(k) is str for k in key) and key in pending,
                f"line {line} is an unknown or duplicate run")
        case = pending.pop(key)
        measured = plan(key, case)["measureMs"]
        expected = {"case", "format", "database", "tree", "steps"}
        if measured:
            expected.add("elapsedMs")
        require(set(record) == expected, f"{key} wrong trace fields")
        tree = record["tree"] if tree is None else tree
        require(type(tree) is str and re.fullmatch("[0-9a-f]{40}", tree) and tree == record["tree"],
                f"{key} malformed or mismatched tree")
        try:
            compare(case, record["steps"])
        except ValueError as err:
            raise ValueError(f"{key} {err}") from err
        if measured:
            elapsed = record["elapsedMs"]
            require(type(elapsed) is int and elapsed >= 0, f"{key} invalid duration")
            timings[key[:2]].append(elapsed)
    if pending:
        raise ValueError(f"{len(pending)} runs missing, including {next(iter(pending))}")
    for (name, fmt), elapsed in sorted(timings.items()):
        limit = TARGETS_MS.get(fmt) if name.startswith("O04.ready-") else None
        note = f", {sum(n > limit for n in elapsed)} over the {limit} ms target" if limit else ""
        print(f"{name} {fmt}, {min(elapsed)}–{max(elapsed)} ms{note}")
    print(f"All supplied observations match for tree {tree}. Driver provenance needs independent review.")


def reject(function, *args):
    try:
        function(*args)
    except ValueError:
        return
    raise ValueError(f"negative control escaped {function.__name__}")


def controls():
    # Isolated checker calibration. No application records or success artifacts are emitted.
    for case in CASES:
        steps = [dict(facts=step.facts, effects=list(step.effects)) for step in case.steps]
        compare(case, steps)
        reject(compare, case, steps[:-1])
        for i, step in enumerate(steps):
            def substitute(**changes):
                record = steps.copy()
                record[i] = {**step, **changes}
                reject(compare, case, record)

            field = next(iter(step["facts"]))
            substitute(facts={**step["facts"], field: {"mutated": True}})
            substitute(effects=step["effects"] + ["unlink:protected"])
            if step["effects"]:
                substitute(effects=step["effects"][1:])
                substitute(effects=step["effects"] + step["effects"][:1])
    reject(replay, [])
    reject(replay, ['{"case":"unknown"}'])
    reject(replay, ['{"case":"bad","case":"other"}'])

    def reorder(name, effects, valid):
        case = next(c for c in CASES if c.name == name)
        steps = [dict(facts=s.facts, effects=list(s.effects)) for s in case.steps]
        steps[0]["effects"] = effects.split()
        if valid:
            compare(case, steps)
        else:
            reject(compare, case, steps)

    reorder("F02.extension", "notify:alice activate:v3", False)
    reorder("S02.push", "add:E file-list:E", False)
    reorder("S02.push", "file-list:E add:E inspect:E", True)
    # A proof for one version must never authorize the other version.
    reorder("F03.cuts", "prove:4k activate:cut prove:cut activate:4k", False)
    reorder("F03.cuts", "prove:cut activate:cut prove:4k activate:4k", True)
    reorder("D01.shared", "add:A file-list:unrelated inspect:A", True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--list", action="store_true", help="show the scope of each product requirement")
    mode.add_argument("--plan", action="store_true", help="write input instructions as JSON Lines")
    mode.add_argument("--traces", type=Path, help="check a complete driver capture in JSON Lines")
    parser.add_argument("--tree", help="require the supplied Git tree for every trace")
    args = parser.parse_args()
    if args.tree and not args.traces:
        parser.error("--tree requires --traces")
    names, coverage = validate()
    if args.plan:
        for key, case in runs():
            print(json.dumps(plan(key, case), ensure_ascii=False))
    elif args.list:
        for req, title in names.items():
            formats, reason = EXCEPTIONS.get(req, (FORMATS, ""))
            print(f"{req} {title} [{', '.join(formats)}] {reason}".rstrip())
    elif args.traces:
        with args.traces.open() as records:
            replay(records, args.tree)
    else:
        controls()
        cells = sum(len(f.intersection(FORMATS)) for f in coverage.values())
        print(f"{len(names)} requirements, {cells}/{len(names)*len(FORMATS)} applicable production cells, "
              f"{len(names)*len(FORMATS)-cells} reasoned exclusions, plus one fictional album cell.")
        print(f"{len(CASES)} scenarios, {sum(1 for _ in runs())} planned runs across fresh and converted databases.")
        print("Specification and negative controls checked. No application driver executed.")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as err:
        sys.exit(f"Behavior check failed: {err}")
