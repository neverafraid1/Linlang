"""Contracts for the per-method route inventory and the test-only PG log join."""

import collections
import csv
import gzip
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "audit_http_sql", Path(__file__).with_name("audit-http-sql.py")
)
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


class HttpSqlAudit(unittest.TestCase):
    def test_reviewed_operations_match_router_and_identify_gaps(self):
        routes = audit.inventory()
        with (audit.ROOT / "docs/pg19-http-sql-coverage.tsv").open() as stream:
            rows = list(csv.DictReader(stream, delimiter="\t"))
        handlers = collections.defaultdict(set)
        self.assertEqual(len(rows), len(routes))
        self.assertEqual({(r["method"], r["path"]) for r in rows}, set(routes))
        for row in rows:
            route = routes[row["method"], row["path"]]
            self.assertEqual(row["area"], Path(route["source"]).parts[4].split(".")[0])
            self.assertEqual(row["handler"], route["handler"])
            self.assertIn(row["kind"], {"N", "R", "W", "C", "J"})
            self.assertIn(row["gate"], {"public", "image", "auth"})
            self.assertTrue(row["review"])
            statuses = [pair.split("x") for pair in row["statuses"].split(",")]
            self.assertTrue(all(int(count) > 0 for _, count in statuses))
            success = any(audit.observed_success(int(status)) for status, _ in statuses)
            self.assertTrue(row["error_only"])
            self.assertEqual(success, row["error_only"] == "-")
            refs = set()
            for field in ("direct_sql", "job_sql"):
                if row[field] != "-":
                    for key in row[field].split(","):
                        self.assertRegex(key, r"^[a-f0-9]{10}$")
                        refs.add(key)
                        handlers[key].add(row["handler"])
            self.assertEqual(bool(refs), int(row["peak"]) > 0)
            if row["repeated"] != "-":
                for item in row["repeated"].split(","):
                    key, count = item.split("x")
                    self.assertIn(key, refs)
                    self.assertLessEqual(2, int(count))
                    self.assertLessEqual(int(count), int(row["peak"]))
        with (audit.ROOT / "docs/pg19-http-sql-scans.tsv").open() as stream:
            scans = list(csv.DictReader(stream, delimiter="\t"))
        self.assertEqual(len(scans), len({row["ref"] for row in scans}))
        for row in scans:
            self.assertIn(row["ref"], handlers)
            self.assertEqual(row["handlers"].split(","), sorted(handlers[row["ref"]]))
            for field in ("preview_generic_seq_scan", "scenario", "review"):
                self.assertTrue(row[field])

    def test_registered_operations_match_snapshot(self):
        routes = audit.inventory()
        self.assertEqual({route for _, route in routes}, set(audit.SNAPSHOT.read_text().splitlines()))
        self.assertEqual(collections.Counter(k[0] for k in routes),
                         dict(GET=227, HEAD=29, POST=177, DELETE=36, PUT=2, ANY=2))

    def test_chains_factories_and_closure_literals(self):
        self.assertEqual(list(audit.bindings("get(read).head(info).delete(remove)")),
                         [("GET", "read"), ("HEAD", "info"), ("DELETE", "remove")])
        self.assertEqual(list(audit.bindings(
            "legacy_playback_report(PlaybackReportKind::Start).delete(stopped)"
        )), [("POST", "legacy_playback_report"), ("DELETE", "stopped")])
        self.assertEqual(list(audit.bindings(
            'post(|s,a|handle(s,a,".delete(unrelated)")).layer(DefaultBodyLimit::disable())'
        )), [("POST", "handle")])
        for expr in ["get(read).trace(unknown)", "alias(get(read))", "get(read).", "post("]:
            with self.subTest(expr=expr), self.assertRaises(ValueError):
                list(audit.bindings(expr))

    def test_route_source_aliases_and_test_exclusion(self):
        with tempfile.TemporaryDirectory() as tmp:
            file = Path(tmp) / "routes.rs"
            file.write_text('''
            get(read).head(info) => .route("/A").route("/B")
            .route("/C", axum::routing::delete(clear))
            // .route("/comment", get(skip))
            #[cfg(test)] mod tests { r.route("/test", get(skip)) }
            ''')
            found = [row[:3] for row in audit.declarations(file)]
            self.assertEqual(found, [
                ("/A", "GET", "read"), ("/A", "HEAD", "info"),
                ("/B", "GET", "read"), ("/B", "HEAD", "info"),
                ("/C", "DELETE", "clear"),
            ])
            file.write_text('router.route(path, post(write))')
            with self.assertRaisesRegex(ValueError, "computed route"):
                list(audit.declarations(file))

    def test_head_any_and_repeats_are_per_request(self):
        routes = {(m, p): dict(method=m, route=p) for m, p in
                  [("HEAD", "/A"), ("GET", "/A"), ("GET", "/B"), ("ANY", "/C")]}
        def event(method, route, status, *statements):
            return dict(method=method, route=route, status=status, statements=statements)
        report, skipped = audit.observations(routes, [
            event("HEAD", "/emby/A", 200),
            event("HEAD", "/B", 200, "read", "read", "auth"),
            event("GET", "/B", 403, "auth", "read"),
            event("POST", "/C", 101),
            event("POST", "/A", 405), event("GET", None, 404),
        ])
        self.assertEqual(skipped, {405: 1, 404: 1})
        rows = {(r["method"], r["route"]): r for r in report}
        self.assertEqual(rows["GET", "/A"]["requests"], 0)
        self.assertEqual(rows["HEAD", "/A"]["requests"], 1)
        self.assertEqual(rows["GET", "/B"]["repeated"], {"read": 2})
        self.assertEqual(rows["GET", "/B"]["peak_per_request"], 3)
        self.assertEqual(rows["ANY", "/C"]["succeeded"], 1)

    def test_workers_follow_origin_and_can_finish_after_response(self):
        with tempfile.TemporaryDirectory() as tmp:
            events = Path(tmp) / "events"
            events.write_text(
                'HTTP_SQL_JOB {"origin":"one","statement":"begin"}\n'
                'HTTP_SQL {"origin":"two","statements":["other"]}\n'
                'test … HTTP_SQL {"origin":"one","statements":["auth"]}\n'
                'HTTP_SQL_JOB {"origin":"one","statement":"commit"}\n'
            )
            two, one = list(audit.read_events([events]))
            self.assertEqual(two["owned"], [])
            self.assertEqual(one["owned"], ["begin", "commit"])
            events.write_text('HTTP_SQL_JOB {"origin":"missing","statement":"s"}\n')
            with self.assertRaisesRegex(ValueError, "no recorded response"):
                list(audit.read_events([events]))

    def test_compare_records_job_repeats_and_new_or_removed_fingerprints(self):
        with tempfile.TemporaryDirectory() as tmp:
            old, out = Path(tmp) / "old.tsv", Path(tmp) / "out.tsv"
            old.write_text("method\tpath\tpeak\tdirect_sql\tjob_sql\nGET\t/A\t2\t-\told\n")
            routes = {("GET", "/A"): {"method": "GET", "route": "/A"}}
            events = [dict(method="GET", route="/A", status=200,
                           statements=["read"], owned=["job", "job"])]
            rows, _ = audit.observations(routes, events)
            audit.write_comparison(rows, old, out)
            with out.open() as stream:
                row, = csv.DictReader(stream, delimiter="\t")
            self.assertEqual((row["old_peak"], row["peak"]), ("2", "3"))
            self.assertEqual((row["added"], row["removed"]), ("job,read", "old"))
            self.assertEqual((row["job_sql"], row["repeated"]), ("job", "jobx2"))
            # A second capture must compare against the previous observation,
            # including owned jobs, rather than the historic audit.
            next_capture = Path(tmp) / "next.tsv"
            audit.write_comparison(rows, out, next_capture)
            with next_capture.open() as stream:
                same, = csv.DictReader(stream, delimiter="\t")
            self.assertEqual((same["old_peak"], same["added"], same["removed"]), ("3", "-", "-"))
            with self.assertRaisesRegex(ValueError, "inventory"):
                audit.write_comparison([], old, out)

    def test_test_database_only_maximum_plan_and_unplanned_control(self):
        sql = "SELECT id FROM people"
        key = audit.fingerprint(sql)
        commit = audit.fingerprint("COMMIT")
        def plan(blocks):
            tree = {"Plan": {
                "Node Type": "Nested Loop", "Actual Loops": 1, "Shared Hit Blocks": blocks,
                "Shared Read Blocks": 1, "Plans": [
                    {"Node Type": "Seq Scan", "Relation Name": "people", "Actual Loops": 3,
                     "Actual Rows": 2, "Rows Removed by Filter": 5},
                    {"Node Type": "Index Scan", "Index Name": "unused", "Actual Loops": 0},
                    {"Node Type": "Index Scan", "Index Name": "idx", "Actual Loops": 1},
                ],
            }, "Query Text": " " + sql + "\n"}
            return "duration: 0.001 ms  plan:\n" + json.dumps(tree)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "db.gz"
            with gzip.open(path, "wt") as out:
                for db, msg in [("prod", plan(99)), ("qa_test", plan(4)), ("qa_test", plan(2)),
                                ("qa_test", "statement: COMMIT"), ("qa_test", "execute x: SELECT 1")]:
                    print(json.dumps({"dbname": db, "message": msg}), file=out)
            rows = audit.plan_observations([path], {key, commit})
        self.assertEqual(set(rows), {key, commit})
        self.assertIsNone(rows[commit]["plan"])
        self.assertEqual(rows[key]["plan_count"], 2)
        self.assertEqual(rows[key]["max_shared_blocks"], 5)
        self.assertEqual(rows[key]["indexes"], ["idx"])
        self.assertEqual(rows[key]["seq_scan_rows"], {"people": 21})


if __name__ == "__main__":
    unittest.main()
