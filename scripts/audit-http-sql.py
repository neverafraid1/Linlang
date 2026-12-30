#!/usr/bin/env python3
"""Inventory explicit Axum operations and join in-process HTTP observations.

Usage: python3 scripts/audit-http-sql.py [--events test.log] [--json output.json]
GET also serves HEAD unless overridden. ANY is one method-independent handler.
"""

import argparse
import collections
import csv
import gzip
import hashlib
import json
import re
from pathlib import Path

try:
    from rust_lex import delimiter_pairs, tokens
except ModuleNotFoundError:  # unittest invoked from the repository root
    from scripts.rust_lex import delimiter_pairs, tokens

ROOT = Path(__file__).resolve().parents[1]
API = ROOT / "crates/emby-api/src"
SNAPSHOT = API / "middleware/registered_api_routes.txt"
METHOD = re.compile(
    r"(?:axum::routing::)?(get|post|put|delete|head|patch|options|any)"
    r"\((?:([\w:]+)|\|[^|]*\|([\w:]+)\(.*\))\)", re.S
)
PLAYBACK = re.compile(r"(playback_report|legacy_playback_report)\(PlaybackReportKind::(Start|Progress)\)")


def bindings(expression):
    """Parse only the known MethodRouter forms. Never skip unknown verbs."""
    words = [word for word, *_ in tokens(expression)]
    pairs = delimiter_pairs(words)
    start = 0
    while start < len(words):
        opening = words.index("(", start)
        if opening not in pairs:
            raise ValueError(f"unbalanced router call in {expression}")
        end = pairs[opening] + 1
        part = "".join(words[start:end])
        if match := METHOD.fullmatch(part):
            yield match[1].upper(), match[2] or match[3]
        elif match := PLAYBACK.fullmatch(part):
            yield "POST", match[1]
        elif not (start and part in {"layer(DefaultBodyLimit::disable())", "with_state(previews)"}):
            raise ValueError(f"unsupported router call {part}")
        if end < len(words) and (words[end] != "." or end + 1 == len(words)):
            raise ValueError(f"unexpected suffix in {expression}")
        start = end + 1


def declarations(file):
    text = file.read_text()
    text = re.split(r"#\[cfg\(test\)\]\s*mod\s+\w+\s*\{", text, maxsplit=1)[0]
    tok = [t for t in tokens(text) if not t[0].startswith("//")]
    w = [t[0] for t in tok]
    pairs = delimiter_pairs(w)
    for i, word in enumerate(w):
        if word != "route" or w[i - 1] != "." or w[i + 1:i + 2] != ["("]:
            continue
        if not w[i + 2].startswith('"/'):
            # The subtitle_aliases! macro expands the pairs handled below.
            if w[i + 2] not in ("$", "path") or file.parent.name != "subtitles":
                raise ValueError(f"{file}:{tok[i][1]}: unknown computed route")
            continue
        path = json.loads(w[i + 2])
        end = pairs[i + 1]
        if w[i + 3] == ",":
            expr = "".join(w[i + 4:end]).rstrip(",")
        else:
            # Subtitle aliases are two .route(path) calls sharing a method list.
            prefix = "".join(w[max(0, i - 35):i])
            m = re.search(r"((?:get|post|delete)\(\w+\)(?:\.head\(\w+\))?)=>(?:\.route\(\"[^\"]+\"\))?\.$", prefix)
            if not m:
                raise ValueError(f"{file}:{tok[i][1]}: unsupported route macro")
            expr = m[1]
        try:
            methods = list(bindings(expr))
        except ValueError as error:
            raise ValueError(f"{file}:{tok[i][1]}: {error}") from error
        if not methods:
            raise ValueError(f"{file}:{tok[i][1]}: no method in {expr}")
        for method, handler in methods:
            yield path, method, handler, tok[i][1]


def inventory():
    paths = {path.casefold(): path for path in SNAPSHOT.read_text().splitlines()}
    routes = {}
    for file in sorted((API / "routes").rglob("*.rs")):
        if "tests" in file.parts or file.stem == "tests" or file.stem.endswith("_tests"):
            continue
        for path, method, handler, line in declarations(file):
            canonical = paths[path.casefold()]
            key = method, canonical
            row = routes.setdefault(key, dict(
                method=method, route=canonical, handler=handler,
                source=str(file.relative_to(ROOT)), line=line,
            ))
            if row["handler"] != handler:
                raise ValueError(f"{key}: conflicting handler {handler}")
    missing = sorted(set(paths.values()) - {path for _, path in routes})
    if missing:
        raise ValueError(f"unaccounted snapshot paths: {missing}")
    return routes


def read_events(files):
    # A worker may have finished before or after the HTTP response. Never
    # infer attribution from timestamps, connection IDs or log adjacency.
    jobs = collections.defaultdict(list)
    events = []
    for file in files:
        with file.open() as stream:
            for line in stream:
                if "HTTP_SQL {" in line:
                    events.append(json.loads(line.split("HTTP_SQL ", 1)[1]))
                elif "HTTP_SQL_JOB {" in line:
                    job = json.loads(line.split("HTTP_SQL_JOB ", 1)[1])
                    jobs[job["origin"]].append(job["statement"])
    for event in events:
        event["owned"] = jobs.pop(event.get("origin"), [])
        yield event
    if jobs:
        raise ValueError(f"{len(jobs)} worker origins have no recorded response")


def match_operation(routes, method, route):
    if not route:
        return None
    if route.startswith("/emby/"):
        route = route[len("/emby"):]
    for verb in [method, "ANY"] + (["GET"] if method == "HEAD" else []):
        if (verb, route) in routes:
            return verb, route
    return None


def observed_success(status):
    return status == 101 or 200 <= status < 400


def observations(routes, events):
    grouped = collections.defaultdict(list)
    skipped = collections.Counter()
    for event in events:
        op = match_operation(routes, event["method"], event["route"])
        if op:
            grouped[op].append(event)
        else:
            skipped[event["status"]] += 1  # router fallback or unsupported method
    report = []
    for op, row in sorted(routes.items(), key=lambda p: p[0][::-1]):
        group = grouped.get(op, [])
        statuses = collections.Counter(e["status"] for e in group)
        peak = collections.Counter()
        direct, owned = set(), set()
        for event in group:
            direct.update(event["statements"])
            owned.update(event.get("owned", []))
            peak |= collections.Counter([*event["statements"], *event.get("owned", [])])
        report.append(dict(
            **row, statuses=dict(sorted(statuses.items())), requests=len(group),
            succeeded=sum(observed_success(e["status"]) for e in group),
            peak_per_request=max((len(e["statements"]) + len(e.get("owned", [])) for e in group), default=0),
            direct=sorted(direct), owned=sorted(owned),
            statements=sorted(peak), repeated={k: v for k, v in sorted(peak.items()) if v > 1},
        ))
    return report, skipped


def fingerprint(query):
    return hashlib.sha256(query.strip().encode()).hexdigest()


def walk_plan(plan):
    yield plan
    for node in plan.get("Plans", ()):
        yield from walk_plan(node)


def plan_observations(paths, keys):
    """Only process isolated database jsonlog. Never execute or replay its SQL."""
    result = {}
    for path in paths:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt") as stream:
            for line in stream:
                entry = json.loads(line)
                if not entry.get("dbname", "").endswith("_test"):
                    continue
                message = entry.get("message", "")
                if "plan:\n{" in message:
                    parsed = json.loads(message.split("plan:\n", 1)[1])
                    sql = parsed["Query Text"].strip()
                    root = parsed["Plan"]
                else:
                    # PostgreSQL emits no plan for transaction control, and
                    # failed statements can be absent from auto_explain.
                    match = re.match(r"^(?:execute [^:]+|statement): (.+)", message, re.S)
                    if not match:
                        continue
                    sql, root = match[1].strip(), None
                key = fingerprint(sql)
                if key not in keys:
                    continue
                row = result.setdefault(key, dict(
                    fingerprint=key, sql=sql, plan_count=0, plan=None, max_shared_blocks=0,
                    relations=set(), indexes=set(), seq_scan_rows={},
                ))
                if root is None:
                    continue
                row["plan_count"] += 1
                blocks = root.get("Shared Hit Blocks", 0) + root.get("Shared Read Blocks", 0)
                if row["plan"] is None or blocks > row["max_shared_blocks"]:
                    row.update(plan=root, max_shared_blocks=blocks)
                for node in walk_plan(root):
                    loops = node.get("Actual Loops", 0)
                    if not loops:
                        continue
                    if index := node.get("Index Name"):
                        row["indexes"].add(index)
                    if table := node.get("Relation Name"):
                        row["relations"].add(table)
                        if "Seq Scan" in node["Node Type"]:
                            visits = (node["Actual Rows"] + node.get("Rows Removed by Filter", 0)) * loops
                            scans = row["seq_scan_rows"]
                            scans[table] = max(scans.get(table, 0), visits)
    for row in result.values():
        for field in ("relations", "indexes"):
            row[field] = sorted(row[field])
    return result


def write_comparison(report, baseline, output):
    """Compare observed operations with the reviewed snapshot, including owned work."""
    with baseline.open() as stream:
        previous = {(r["method"], r["path"]): r for r in csv.DictReader(stream, delimiter="\t")}
    if previous.keys() != {(r["method"], r["route"]) for r in report}:
        raise ValueError("reviewed operation inventory differs from current routes")
    keys = {k for r in report for k in r["statements"]}
    if len({k[:10] for k in keys}) != len(keys):
        raise ValueError("ambiguous SQL fingerprint prefix")

    def refs(values):
        return ",".join(sorted(values)) or "-"

    def short(values):
        return {k[:10] for k in values}

    with output.open("w") as out:
        table = csv.writer(out, delimiter="\t", lineterminator="\n")
        table.writerow("method path statuses old_peak peak direct_sql job_sql repeated added removed".split())
        for row in report:
            op = row["method"], row["route"]
            old = previous[op]
            before = set((old["direct_sql"] + "," + old["job_sql"]).split(",")) - {"-"}
            after = short(row["statements"])
            statuses = ",".join(f"{k}x{n}" for k, n in row["statuses"].items()) or "-"
            peaks = refs(f"{k[:10]}x{n}" for k, n in row["repeated"].items())
            table.writerow([*op, statuses, old["peak"], row["peak_per_request"],
                            refs(short(row["direct"])), refs(short(row["owned"])), peaks,
                            refs(after - before), refs(before - after)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=Path, action="append", default=[])
    parser.add_argument("--json", type=Path)
    parser.add_argument("--require-all", action="store_true",
                        help="fail if any declared operation has no request, including error paths")
    parser.add_argument("--pg-log", type=Path, action="append", default=[],
                        help="PostgreSQL jsonlog[.gz] with auto_explain, isolated *_test databases only")
    parser.add_argument("--plans", type=Path, help="private SQL and JSON plans from synthetic tests")
    parser.add_argument("--compare", type=Path, metavar="TSV",
                        help="write the per-operation SQL comparison")
    parser.add_argument("--baseline", type=Path, metavar="TSV",
                        help="use a previous comparison as the baseline (default: docs/pg19-http-sql-coverage.tsv)")
    args = parser.parse_args()
    if args.baseline and not args.compare:
        parser.error("--baseline requires --compare")
    if args.compare and not args.events:
        parser.error("--compare requires --events")
    if args.pg_log and not (args.events and args.plans):
        parser.error("--pg-log requires --events and --plans")
    if args.plans and not args.pg_log:
        parser.error("--plans requires --pg-log")
    routes = inventory()
    report, skipped = observations(routes, read_events(args.events))
    print(len({r["route"] for r in report}), "paths,", len(report), "operations",
          dict(collections.Counter(r["method"] for r in report)))
    if args.events:
        print(sum(r["requests"] for r in report), "requests,",
              sum(bool(r["requests"]) for r in report), "operations requested,",
              sum(bool(r["succeeded"]) for r in report), "with at least one 2xx/3xx or 101,",
              dict(skipped), "unmapped responses by status")
    if args.compare:
        write_comparison(report, args.baseline or ROOT / "docs/pg19-http-sql-coverage.tsv", args.compare)
    if args.json:
        args.json.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
    if args.plans:
        keys = {k for r in report for k in r["statements"]}
        plans = plan_observations(args.pg_log, keys)
        with args.plans.open("w") as out:
            for key, row in sorted(plans.items()):
                print(json.dumps(row, ensure_ascii=False), file=out)
        print(len(keys), "SQL fingerprints,", sum(bool(r["plan"]) for r in plans.values()),
              "with an executed plan,", len(keys - plans.keys()), "missing from PostgreSQL logs")
        if args.require_all and keys - plans.keys():
            raise SystemExit("Incomplete PostgreSQL statement log")
    if args.require_all:
        missing = [f"{r['method']} {r['route']}" for r in report if not r["requests"]]
        if missing:
            raise SystemExit("No HTTP observation for:\n" + "\n".join(missing))


if __name__ == "__main__":
    main()
