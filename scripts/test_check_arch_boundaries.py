"""Unit tests for scripts/check-arch-boundaries.py."""

from __future__ import annotations

import importlib.util
import io
import json
import os
import pathlib
import re
import sys
import tempfile
import tomllib
import unittest
from collections.abc import Iterable
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy

GUARD_SCRIPT = pathlib.Path(__file__).resolve().with_name("check-arch-boundaries.py")
APP = "crates/emby-app"
API = "crates/emby-api"
ROUTES = f"{API}/src/routes"
CEILING_RULE = "emby-api-route-complexity-ceiling"
DOCKER_RULE = "dockerfile-workspace-members"
DOCKERFILE = "docker/Dockerfile"
B15_BASELINE = "scripts/b15-boundaries.json"
W0_DEPENDENCIES = {
    "emby-dto": (),
    "emby-core": (),
    "emby-archive": ("emby-core",),
    "emby-db": ("emby-core",),
    "emby-scanner": ("emby-core",),
    "emby-media": ("emby-core",),
    "emby-cover-render": (),
    "emby-metadata": ("emby-core",),
    "emby-library": ("emby-core", "emby-db", "emby-scanner"),
    "emby-scraping": ("emby-core", "emby-db", "emby-scanner", "emby-metadata"),
    "emby-clouddrive": (),
    "emby-playback": ("emby-core", "emby-db", "emby-dto"),
    "emby-catalog": ("emby-core", "emby-db", "emby-dto"),
    "emby-app": (
        "emby-archive",
        "emby-library", "emby-scraping",
        "emby-catalog",
        "emby-clouddrive",
        "emby-playback",
        "emby-core", "emby-dto", "emby-db", "emby-media", "emby-scanner", "emby-metadata",
        "emby-cover-render",
    ),
    "emby-api": (
        "emby-scraping",
        "emby-catalog",
        "emby-playback",
        "emby-app", "emby-core", "emby-dto",
    ),
    "linlang-server": (
        "emby-library", "emby-scraping",
        "emby-playback",
        "emby-app", "emby-core", "emby-db", "emby-media", "emby-scanner", "emby-metadata",
        "emby-clouddrive", "emby-api",
    ),
}
W0_TEST_DEPENDENCIES = (
    "emby-playback",
    "emby-app", "emby-api", "emby-clouddrive", "emby-core", "emby-db", "emby-media",
    "emby-metadata", "emby-scraping", "linlang-server",
)
W0_PRODUCTION_EDGES = {
    (source, target) for source, targets in W0_DEPENDENCIES.items() for target in targets
}
PG19_LEDGER = "scripts/b15-pg19-tests.json"
CI_WORKFLOW = ".github/workflows/ci.yml"
RELEASE_WORKFLOW = ".github/workflows/release.yml"
MEDIA = "crates/emby-media"
SERVER = "crates/emby-server"
FFMPEG_BINDINGS = """[dependencies.ffmpeg-sys-next]
version = "9.0.0"
optional = true
default-features = false
features = ["avcodec", "avformat"]"""
MEDIA_PROBE = f"""{FFMPEG_BINDINGS}

[features]
default = []
native-probe = ["dep:ffmpeg-sys-next"]
ffmpeg-static = ["native-probe", "ffmpeg-sys-next/static"]"""
SERVER_TARGETS = """[lib]
name = "linlang_server"
path = "src/lib.rs"
[[bin]]
name = "linlang-server"
path = "src/main.rs"
[features]
default = ["native-probe"]
native-probe = ["emby-media/native-probe"]
ffmpeg-static = ["native-probe", "emby-media/ffmpeg-static"]"""
SERVER_TESTS = "crates/emby-server/src/tests.rs"
SCANNER_SERVICE = "crates/emby-server/src/scanner_service.rs"
APP_PG19_TESTS = f"{APP}/src/tasks/pg19.rs"
STARTUP_ORIGIN = "startup_recovers_interrupted_tasks_and_scheduler_claims_only_reserved_slots"
W1_MIGRATION_ORIGINS = (
    "dropped_manual_dispatch_on_full_queue_leaves_task_idle",
    STARTUP_ORIGIN,
    "shutdown_settles_claims_still_in_the_event_queue",
    "server_shutdown_cancels_tasks_without_webhook_and_preserves_user_cancel_webhook",
)
W0_SCANNER_ORIGINS = (
    "full_scan_reconcile_aborts_when_mount_backoff_recorded_even_with_mass_delete",
    "settings_retry_recovers_strict_limits_before_enabling_deletions",
)
W0_SERVER_ORIGINS = (
    *W1_MIGRATION_ORIGINS,
    "empty_minority_mount_blocks_realtime_and_full_library_deletion",
    "full_and_incremental_scans_defer_pending_rename_destination",
    "full_scan_aborts_when_mount_sentinel_file_missing",
    "full_scan_blocks_reconcile_on_partial_submount_loss",
    "full_scan_blocks_reconcile_when_mount_becomes_empty",
    "full_scan_deletions_count_toward_rolling_ceiling_for_subsequent_scan",
    "full_scan_preserves_rename_into_already_scanned_directory",
    "full_scan_respects_tripped_realtime_delete_breaker_below_min_items",
    "graceful_shutdown_flushes_buffered_playback_progress_and_activity",
    "import_jobs_cancel_interrupted_marks_cancelled_with_server_shutdown",
    "import_shutdown_persists_final_snapshot_and_library_errors",
    "mount_loss_during_full_scan_preserves_existing_library_items",
    "native_media_to_non_media_rename_uses_filtered_delete_protection",
    "native_rename_event_preserves_version_id_and_managed_subtitles",
    "real_scanner_keeps_distinct_provider_same_name_series_separate_and_updates_renamed_season_paths",
    "realtime_directory_delete_enforces_ratio_protection_and_preserves_index",
    "realtime_single_file_delete_burst_trips_circuit_breaker",
    "realtime_tv_series_and_season_directory_delete_enforces_descendant_protection",
    "rescan_preserves_uploaded_managed_subtitles_while_syncing_sibling_subtitles",
    "scanner_webhooks_emit_new_deleted_respect_multiversion_and_import_silence",
    "small_empty_mount_requires_explicit_mass_delete_override",
    "watcher_incremental_sidecar_refresh_updates_changed_slots_and_nfo_only",
)


W1_SERVER_ORIGINS = tuple(name for name in W0_SERVER_ORIGINS if name not in W1_MIGRATION_ORIGINS)
W1_APP_NAMES = (*W1_MIGRATION_ORIGINS, "full_fs_queue_does_not_block_dispatch")
W1_APP_TESTS = {f"tasks::pg19::{name}" for name in W1_APP_NAMES}
RETAINED_ORIGIN = "graceful_shutdown_flushes_buffered_playback_progress_and_activity"


def pg19_test(name: str) -> str:
    return f"""#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn {name}() {{
    let _ = std::env::var("TEST_DATABASE_URL");
}}"""


def load_guard_module():
    if not GUARD_SCRIPT.exists():
        raise ModuleNotFoundError(f"Missing module file: {GUARD_SCRIPT}")
    spec = importlib.util.spec_from_file_location("check_arch_boundaries", GUARD_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class ArchitectureBoundaryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.guard = load_guard_module()

    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = pathlib.Path(directory.name)
        self.write(f"{APP}/Cargo.toml", '[dependencies]\nemby-db = { path = "../emby-db" }')
        self.write(f"{API}/Cargo.toml", '[dependencies]\nemby-app = { path = "../emby-app" }')
        self.write("crates/emby-db/Cargo.toml", "[dependencies]\nsqlx.workspace = true")
        self.write(f"{APP}/src/lib.rs", "pub use emby_db::models;")
        self.write(f"{API}/src/lib.rs", "use axum::Json;")

    def write(self, relative: str, source: str) -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source + "\n", encoding="utf-8")

    def write_routes(self, declarations: str) -> None:
        self.write(f"{API}/src/lib.rs", "pub mod routes;")
        self.write(f"{ROUTES}/mod.rs", declarations)

    def run_guard(self, ceiling: int | None = None) -> tuple[int, str]:
        options = {} if ceiling is None else {"max_api_route_complexity_exemptions": ceiling}
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            status = self.guard.main(["--root", str(self.root)], **options)
        return status, output.getvalue()

    def assert_clean(self, ceiling: int | None = None) -> None:
        status, output = self.run_guard(ceiling)
        self.assertEqual(status, 0, output)
        self.assertIn("0 violations", output)

    def assert_violation(
        self, path: str, line: int, rule: str, ceiling: int | None = None
    ) -> None:
        status, output = self.run_guard(ceiling)
        self.assertEqual(status, 1, output)
        self.assertIn(f"{path}:{line}: {rule}: ", output)
        self.assertEqual(output.count(f": {rule}: "), 1, output)

    def write_b15_workspace(self, *, baseline: bool = False) -> None:
        """Opt into the complete workspace without changing the minimal legacy fixture."""
        members = {name: f"crates/{name}" for name in W0_DEPENDENCIES}
        members["linlang-server"] = "crates/emby-server"
        members["emby-integration-tests"] = "tests"
        self.write("Cargo.toml", f"""[workspace]
resolver = "2"
members = {json.dumps(list(members.values()))}
[workspace.dependencies]""")
        for name, member in members.items():
            targets = W0_TEST_DEPENDENCIES if member == "tests" else W0_DEPENDENCIES[name]
            manifest = [
                "[package]", f'name = "{name}"', 'version = "0.1.0"', 'edition = "2024"',
                "[dependencies]",
            ]
            for target in targets:
                path = pathlib.Path(os.path.relpath(members[target], member)).as_posix()
                manifest.append(f'{target} = {{ path = "{path}" }}')
            if name == "emby-media":
                manifest.append(MEDIA_PROBE)
            if name == "linlang-server":
                manifest.append(SERVER_TARGETS)
                self.write(f"{member}/src/lib.rs", "pub mod wiring;")
                self.write(f"{member}/src/wiring.rs", "pub fn build_task_wiring() {}")
            self.write(f"{member}/Cargo.toml", "\n".join(manifest))
            if name == "linlang-server":
                self.write(f"{member}/src/main.rs", "fn main() {}")
            else:
                self.write(f"{member}/src/lib.rs", "")

        self.write(f"{APP}/src/lib.rs", "pub mod runtime;")
        self.write(f"{APP}/src/runtime/mod.rs", "")
        self.write(f"{API}/src/lib.rs", "pub mod state;\npub mod routes;")
        self.write(f"{API}/src/state/mod.rs", "")
        routers = ("items", "sessions", "images", "library", "taxonomy")
        self.write(f"{ROUTES}/mod.rs", "\n".join(f"mod {name};" for name in routers))
        for name in routers:
            self.write(f"{ROUTES}/{name}/mod.rs", "")
        (self.root / "scripts").mkdir()
        if baseline:
            self.write_b15_baseline()

    def write_b15_baseline(self) -> None:
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            try:
                status = self.guard.main(["--root", str(self.root), "--write-b15-baseline"])
            except SystemExit as error:
                status = error.code
        self.assertEqual(status, 0, output.getvalue())
        self.assertTrue((self.root / B15_BASELINE).is_file(), output.getvalue())

    def append_fixture(self, relative: str, declarations: str) -> int:
        """Return the first line of the added declarations for diagnostic checks."""
        source = (self.root / relative).read_text(encoding="utf-8")
        self.write(relative, source + declarations)
        return source.count("\n") + 1

    def b15_failure(self) -> str:
        status, output = self.run_guard()
        self.assertEqual(status, 1, output)
        return output

    def assert_b15_diagnostic(
        self, output: str, path: str, line: int, rule: str, *details: str
    ) -> None:
        prefix = f"{path}:{line}: {rule}: "
        self.assertRegex(output, rf"(?m)^{re.escape(prefix)}.*" + ".*".join(map(re.escape, details)))

    def write_pg19_config(self, ledger: dict) -> None:
        """Give each declared CI group a matching step and a disposable database."""
        self.write(PG19_LEDGER, json.dumps(ledger, indent=2))
        groups = ledger["ci_groups"]
        databases = " ".join(group["database"] for group in groups.values())
        workflow = f"""on: [push]
jobs:
  pg19-integration:
    runs-on: ubuntu-24.04
    services:
      postgres:
        image: postgres:19-trixie
        env:
          POSTGRES_DB: linlang_ci_test
          POSTGRES_USER: linlang
          POSTGRES_PASSWORD: password
        ports:
          - 5432:5432
    steps:
      - name: Create isolated test databases
        env:
          POSTGRES_CONTAINER: ${{{{ job.services.postgres.id }}}}
        run: |
          for db in {databases}; do
            docker exec "$POSTGRES_CONTAINER" createdb -U linlang -T linlang_ci_test "$db"
          done"""
        for group in groups.values():
            package = group["package"]
            selector = f" {group['filter']}" if group["filter"] else ""
            command = f"cargo test --package {package} --locked{selector} -- --ignored"
            # A filter ending in :: cannot precede a space in a plain YAML scalar.
            if selector:
                command = f"|\n          {command}"
            workflow += f"""

      - name: Test {package} against PostgreSQL 19
        env:
          TEST_DATABASE_URL: postgres://linlang:password@127.0.0.1:5432/{group['database']}
        run: {command}"""
        self.write(CI_WORKFLOW, workflow)

    def write_pg19_workspace(self) -> dict:
        self.write_b15_workspace(baseline=True)
        self.append_fixture("crates/emby-server/src/main.rs", """mod scanner_service;
#[cfg(test)]
mod tests;""")
        self.write(f"{APP}/src/lib.rs", "mod tasks;")
        self.write(f"{APP}/src/tasks/mod.rs", "#[cfg(test)]\nmod pg19;")
        scanner_tests = "\n\n".join(f"""    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL 19 test database"]
    async fn {name}() {{
        let _ = std::env::var("TEST_DATABASE_URL");
    }}""" for name in W0_SCANNER_ORIGINS)
        self.write(SCANNER_SERVICE, f"#[cfg(test)]\nmod tests {{\n{scanner_tests}\n}}")

        tests = []
        for path, module, origins in (
            (SCANNER_SERVICE, "scanner_service::tests", W0_SCANNER_ORIGINS),
            (SERVER_TESTS, "tests", W0_SERVER_ORIGINS),
        ):
            for name in origins:
                tests.append({
                    "origin_package": "linlang-server",
                    "origin_file": path,
                    "origin_test": name,
                    "destinations": [{
                        "package": "linlang-server", "test": f"{module}::{name}", "ci_group": "server",
                    }],
                    "kind": "pg19",
                    "environment": "TEST_DATABASE_URL",
                })
        ledger = {
            "schema_version": 1,
            "wave": "W5",
            "origin_counts": {SCANNER_SERVICE: 2, SERVER_TESTS: 26},
            "additional_tests": [],
            "ci_groups": {
                "server": {
                    "package": "linlang-server", "database": "linlang_ci_server_test",
                    "filter": None, "environment": "TEST_DATABASE_URL",
                },
                "app": {
                    "package": "emby-app", "database": "linlang_ci_app_test",
                    "filter": "tasks::pg19::", "environment": "TEST_DATABASE_URL",
                },
            },
            "w1_migration_origins": list(W1_MIGRATION_ORIGINS),
            "tests": tests,
        }
        for test in tests:
            name = test["origin_test"]
            if name in W1_MIGRATION_ORIGINS:
                names = [name]
                if name == W1_MIGRATION_ORIGINS[0]:
                    names.append(W1_APP_NAMES[-1])
                self.set_app_destinations(test, *names)
        self.write_w1_pg19_destinations(ledger)
        return ledger

    def set_app_destinations(self, entry: dict, *names: str) -> None:
        entry["destinations"] = [
            {"package": "emby-app", "test": f"tasks::pg19::{name}", "ci_group": "app"}
            for name in names
        ]

    def write_additional_pg19_test(self) -> dict:
        ledger = self.write_pg19_workspace()
        self.append_fixture(APP_PG19_TESTS, pg19_test("late_registration"))
        ledger["additional_tests"] = [{
            "package": "emby-app", "test": "tasks::pg19::late_registration", "ci_group": "app",
            "environment": "TEST_DATABASE_URL", "kind": "pg19",
        }]
        self.write_pg19_config(ledger)
        self.assert_pg19_errors()
        return ledger

    def assert_ignored_pg_tests(self, package: str, expected: set[str]) -> None:
        collect = getattr(self.guard, "collect_ignored_pg_tests", None)
        self.assertIsNotNone(collect, "missing collect_ignored_pg_tests(root, package)")
        self.assertEqual(collect(self.root, package), expected)

    def assert_pg19_errors(self, *expected: str) -> None:
        errors = [message for *_, message in self.guard.pg19_ledger_violations(self.root)]
        self.assertCountEqual(errors, expected)

    def assert_pg19_violation(self, *, count: int | None = None) -> None:
        status, output = self.run_guard()
        self.assertIn(": b15-pg19-ledger: ", output)
        self.assertEqual(status, 1, output)
        violations = list(self.guard.pg19_ledger_violations(self.root))
        self.assertTrue(violations)
        if count is not None:
            self.assertEqual(len(violations), count)
        for path, line, rule, message in violations:
            self.assertEqual(rule, "b15-pg19-ledger")
            relative = path.relative_to(self.root).as_posix()
            self.assert_b15_diagnostic(output, relative, line, rule, message)

    def write_excluded_ignored_tests(self) -> None:
        self.append_fixture(f"{APP}/src/lib.rs", "mod backup;")
        self.write(f"{APP}/src/backup/mod.rs", "#[cfg(test)]\nmod tests;")
        self.write(f"{APP}/src/backup/tests.rs", """#[test]
#[ignore = "Requires disposable PostgreSQL + matching pg_dump/pg_restore"]
fn postgres_dump_restore_and_automatic_rollback() {
    let _ = std::env::var("LINLANG_BACKUP_TEST_DATABASE_URL");
}""")
        self.append_fixture(f"{APP}/src/runtime/mod.rs", "mod cache;")
        self.write(f"{APP}/src/runtime/cache.rs", """#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore = "requires REDIS_TEST_URL"]
    async fn shared_cache_isolates_restarts_and_old_session_keys() {
        let _ = std::env::var("REDIS_TEST_URL");
    }
}""")
        self.append_fixture("crates/emby-clouddrive/src/lib.rs", "mod client;")
        self.write("crates/emby-clouddrive/src/client.rs", """#[cfg(test)]
mod tests {
    #[tokio::test]
    #[ignore = "live local CloudDrive2 read-only wire probe; set CLOUDDRIVE_LIVE_URL"]
    async fn live_clouddrive2_readonly_system_info_and_auth_probe() {
        let _ = std::env::var("CLOUDDRIVE_LIVE_URL");
    }
}""")

    def assert_w1_rejected(self, path: str) -> None:
        """Require a diagnostic on the offending input, even in a multi-file fixture."""
        output = self.b15_failure()
        self.assertRegex(output, rf"(?m)^{re.escape(path)}:\d+: \S+: ")

    def assert_forbidden_rust(self, path: str, snippets: Iterable[str]) -> None:
        self.write(path, "")
        self.assert_clean()
        for source in snippets:
            with self.subTest(path=path, source=source):
                self.write(path, source)
                self.assert_w1_rejected(path)
        self.write(path, "")

    def check_isolated_manifest(self, crate: str) -> None:
        # Exercise the per-crate rules independently. The full B-15 graph already
        # rejects these edges and would hide omissions in the manifest checks.
        self.write_b15_workspace()
        path = f"crates/{crate}/Cargo.toml"
        original = (self.root / path).read_text(encoding="utf-8")
        package = original.removesuffix("[dependencies]\n")
        line = package.count("\n") + 2
        targets = [name for name in W0_DEPENDENCIES if name != crate]
        targets.append("emby-integration-tests")
        for index, target in enumerate(targets):
            self.append_fixture(
                "Cargo.toml", f'shared{index} = {{ package = "{target}", version = "0.1.0" }}'
            )
        self.assertEqual(list(self.guard.manifest_violations(self.root)), [])

        for index, target in enumerate(targets):
            directory = {"linlang-server": SERVER, "emby-integration-tests": "tests"}.get(
                target, f"crates/{target}"
            )
            relative = pathlib.Path(os.path.relpath(directory, f"crates/{crate}")).as_posix()
            direct = f'{target} = {{ path = "{relative}" }}'
            alias = f'bridge = {{ package = "{target}", version = "0.1.0" }}'
            for table, declaration in (
                ("dependencies", direct),
                ("dev-dependencies", direct),
                ("build-dependencies", direct),
                ("target.'cfg(unix)'.dependencies", direct),
                ("target.'cfg(unix)'.dev-dependencies", alias),
                ("target.'cfg(unix)'.build-dependencies", alias),
                ("dependencies", alias),
                ("dependencies", f'{target} = {{ version = "0.1.0", optional = true }}'),
                ("dependencies", f"shared{index}.workspace = true"),
            ):
                with self.subTest(crate=crate, table=table, dependency=declaration):
                    self.write(path, f"{package}[{table}]\n{declaration}")
                    errors = list(self.guard.manifest_violations(self.root))
                    self.assertTrue(
                        any(file == self.root / path and number == line and target in message
                            for file, number, _, message in errors),
                        f"Expected a manifest violation for {crate} -> {target}, got {errors}",
                    )
        self.write(path, original)

    def test_w2_core_rejects_dto_even_when_renamed(self) -> None:
        self.write_b15_workspace()
        self.write_b15_baseline()
        path = "crates/emby-core/Cargo.toml"
        line = self.append_fixture(path, 'wire = { package = "emby-dto", path = "../emby-dto" }')
        self.assert_b15_diagnostic(
            self.b15_failure(), path, line, "b15-dependency", "emby-core", "emby-dto"
        )

    def test_w2_core_forbids_renamed_infrastructure_dependencies(self) -> None:
        self.write_b15_workspace()
        path = "crates/emby-core/Cargo.toml"
        original = (self.root / path).read_text(encoding="utf-8")
        for target in ("axum", "sqlx", "redis", "emby-dto", "serde"):
            with self.subTest(package=target):
                self.write(path, original + f'bridge = {{ package = "{target}", version = "1" }}\n')
                violations = list(self.guard.manifest_violations(self.root))
                if target == "serde":
                    self.assertEqual(violations, [])
                else:
                    self.assertTrue(any(
                        file == self.root / path and target in message
                        for file, _, _, message in violations
                    ), violations)

    def test_w2_playstate_owns_explicit_writes(self) -> None:
        path = "crates/emby-db/src/repo/users.rs"
        for source in (
            'const SQL: &str = "INSERT INTO user_item_data (user_id) VALUES ($1)";',
            'const SQL: &str = r#"UPDATE ONLY "public"."user_item_data" SET played = true"#;',
            'const SQL: &str = "WITH gone AS (delete FROM public.user_item_data returning *)";',
            'const SQL: &str = "MERGE INTO user_item_data AS u USING incoming";',
            'const SQL: &str = "TRUNCATE TABLE user_item_data";',
            'const SQL: &str = "insert /* batch */ into user_item_data";',
            'const SQL: &str = concat!("UPDATE ", "user_item_data SET played = false");',
            "use crate::entities::user_item_data::{Entity as Data}; Data::insert_many(rows);",
            "use crate::entities::user_item_data as data; data::Entity::delete_many();",
            "crate::entities::user_item_data::Entity::update_many();",
            "use crate::entities::user_item_data::ActiveModel as Row; Row { ..Default::default() }.save(tx);",
            "use crate::entities::user_item_data::Entity as Data; copy.into_table(Data);",
            "Query::update().table(user_item_data::Entity);",
            "Query::delete().from_table(UserItemData);",
            'Query::insert().into_table(Alias::new("user_item_data"));',
        ):
            with self.subTest(source=source):
                self.write(path, source)
                self.assert_violation(path, 1, "b15-playstate-write")

    def test_w2_playstate_writes_through_reexports_and_type_aliases(self) -> None:
        self.write("crates/emby-db/src/repo/names.rs", """
            pub(crate) use crate::entities::user_item_data::{Entity as Data, ActiveModel as Row};
            pub(crate) type History = Data;
        """)
        path = "crates/emby-db/src/repo/playstate/read.rs"
        for source in (
            "use super::super::names::History as Log; Log::update_many();",
            "crate::repo::names::Data::delete_by_id(id);",
            "Query::insert().into_table(crate::repo::names::History);",
            "use crate::repo::names::Row as Watch; Watch::default().insert(tx);",
            "use crate::entities::user_item_data::*; Entity::delete_many();",
        ):
            with self.subTest(source=source):
                self.write(path, source)
                self.assert_violation(path, 1, "b15-playstate-write")

    def test_w2_playstate_forbids_raw_writes_above_db(self) -> None:
        path = f"{APP}/src/history.rs"
        self.write(path, 'const SQL: &str = "INSERT INTO user_item_data VALUES ($1)";')
        self.assert_violation(path, 1, "b15-playstate-write")

    def test_w2_playstate_allows_reads_and_table_owned_mutations(self) -> None:
        self.write("crates/emby-db/src/repo/users.rs", """
            use crate::entities::user_item_data::Entity as Data;
            let rows = Data::find().all(tx);
            Query::select().from(Data);
            Query::insert().into_table(Users);
            let sql = "SELECT * FROM user_item_data FOR UPDATE";
            let sql = "DELETE FROM user_item_data_history";
            // UserItemData::delete_many();
        """)
        self.write("crates/emby-db/src/repo/playstate/remote.rs",
                   'const SQL: &str = "UPDATE user_item_data SET played = true";')
        self.write("crates/emby-db/src/repo/playstate/local.rs", "UserItemData::insert(row);")
        self.assert_clean()

    def test_w2_merge_does_not_depend_on_scanner(self) -> None:
        self.write_b15_workspace()
        self.write_b15_baseline()
        self.assert_forbidden_rust("crates/emby-metadata/src/merge.rs", (
            "use emby_scanner::nfo::field_locked;",
            "use emby_scanner as scanner;",
        ))
        self.assert_forbidden_rust("crates/emby-metadata/src/merge/fields.rs", (
            "pub use emby_scanner::nfo::*;",
        ))

    def test_w2_error_ownership(self) -> None:
        self.write_b15_workspace()
        self.write_b15_baseline()
        for crate in ("emby-core", "emby-db", "emby-media", "emby-metadata", "emby-scanner"):
            self.assert_forbidden_rust(f"crates/{crate}/src/error.rs", (
                "use emby_core::error::AppResult;",
                "pub enum AppError {}",
                "impl IntoResponse for MediaError {}",
            ))
        self.assert_forbidden_rust("crates/emby-core/src/lib.rs", (
            "use axum::response::Response;",
            "use redis::Client;",
            "use sqlx::PgPool;",
            "use emby_dto::session;",
            "pub struct AppState {}",
        ))

    def test_playback_decisions_are_independent_of_observers_and_http(self) -> None:
        self.write_b15_workspace()
        self.write_b15_baseline()
        self.assert_forbidden_rust("crates/emby-playback/src/lib.rs", (
            "use emby_core::scrobble::ScrobblePlaybackKind;",
            "struct Clock { last_scrobble_report: i64 }",
            "use emby_clouddrive::CloudDriveService;",
            "fn delivery() { let _ = StatusCode::FOUND; }",
        ))

    def test_w2_narrow_inputs(self) -> None:
        self.write_b15_workspace()
        self.write_b15_baseline()
        media = "crates/emby-media/src/artifacts.rs"
        metadata = "crates/emby-metadata/src/provider.rs"
        self.assert_forbidden_rust(media, (
            "use emby_core::config::{AppConfig as Config};",
            "fn cleanup(cfg: &emby_core::config::AppConfig) {}",
        ))
        self.assert_forbidden_rust(metadata, (
            "pub use emby_core::state::{AppState as State};",
            "fn build(rt: &emby_core::state::RuntimeConfig) {}",
            "use emby_core::config::AppConfig;",
            "fn from_app_state() {}",
        ))
        self.write(media, "// AppConfig\nstruct ArtifactDirs;")
        self.write(metadata, 'const LABEL: &str = "AppState"; struct ProviderConfig;')
        self.assert_clean()

    def test_w1_cover_render_rejects_every_workspace_dependency(self) -> None:
        self.check_isolated_manifest("emby-cover-render")
        self.write_b15_baseline()
        src = "crates/emby-cover-render/src"
        self.write(f"{src}/lib.rs", "mod fonts;")
        self.assert_forbidden_rust(f"{src}/fonts.rs", (
            'const KEY: &str = "LINLANG_FONTS_DIR";',
            'const ROOT: &str = "/usr/share/fonts";',
            'fn find() { let _ = fontconfig::Fontconfig::new(); }',
            "use fontdb as db;",
            'fn load() { let _ = std::fs::read("a.ttf"); }',
            'async fn load() { let _ = tokio::fs::read("a.ttf").await; }',
            "use std::fs as disk;",
            "pub use std::fs;",
            "use std::{fs as disk, io};",
            'fn load() { let _ = File::open("a.ttf"); }',
            'fn load() { let _ = read_dir("."); }',
            'fn get() { let _ = std::env::var("HOME"); }',
            "use std::env as e;",
            "pub use std::env::var;",
            'fn get() { let _ = std::env::var_os("HOME"); }',
        ))

    def test_w1_clouddrive_rejects_dto_through_alias_and_dev_dependencies(self) -> None:
        self.check_isolated_manifest("emby-clouddrive")

    def test_w1_db_rejects_app_state_and_filesystem_events(self) -> None:
        src = "crates/emby-db/src"
        self.write(f"{src}/lib.rs", "mod pool;\nmod repo;")
        self.write(f"{src}/repo/mod.rs", "mod tasks;")
        self.assert_forbidden_rust(f"{src}/pool.rs", (
            "use emby_core::state::{AppState as Shared, FsEvent as Event};",
            "pub use emby_core::state::{AppState, FsEventKind};",
            "use emby_core::state as st; fn f(_: &st::AppState) {}",
            "use emby_core::state::{FsEvent as Event};",
            "pub use emby_core::state::FsEventKind;",
            "fn f(_: &AppState) {}",
            "fn f(_: FsEvent) {}",
            "fn f(_: FsEventKind) {}",
            "fn f(_: &emby_app::runtime::AppState) {}",
            "fn f(_: emby_core::state::FsEvent) {}",
            "fn f(_: emby_core::state::FsEventKind) {}",
            "#[cfg(test)] mod tests { use emby_app::runtime::AppState; }",
        ))
        self.assert_forbidden_rust(f"{src}/repo/tasks.rs", (
            "const BUILTIN_TASKS: &[TaskDefinition] = &[];",
            "fn ensure_builtin_tasks() {}",
            "fn sync_catch_up_default_trigger() {}",
            "fn sync_catch_up_default_trigger_tx() {}",
            'const TITLE: &str = "扫描媒体库";',
            'const TRIGGER: &str = "DailyTrigger";',
            'const TRIGGER: &str = "WeeklyTrigger";',
            'const TRIGGER: &str = "IntervalTrigger";',
            'fn time(t: Value) { let _ = t["TimeOfDayTicks"]; }',
            'fn day(t: Value) { let _ = t["DayOfWeek"]; }',
            "fn next_run_after() {}",
            "use chrono::Datelike;",
            "use chrono::{Timelike as Time};",
            "use tokio::sync::mpsc as queue;",
            "fn f(_: mpsc::Sender<Job>) {}",
            "fn f(tx: Tx) { let _ = tx.try_send(job); }",
            "async fn f(tx: Tx) { let _ = tx.reserve_owned().await; }",
            "fn f(fs_event_tx: Tx) {}",
            "fn f(_: TaskCommand) {}",
        ))

    def test_w1_scanner_and_core_reject_scheduled_task_event(self) -> None:
        for crate, root, module in (
            ("emby-core", "lib", "events"),
            ("emby-scanner", "lib", "watcher"),
            ("emby-server", "main", "scanner_service"),
        ):
            src = f"crates/{crate}/src"
            path = f"{src}/{module}.rs"
            for gate in ("", "#[cfg(test)]\n"):
                with self.subTest(crate=crate, gate=gate):
                    self.write(f"{src}/{root}.rs", f"{gate}mod {module};")
                    self.assert_forbidden_rust(path, (
                        "enum FsEventKind { RunScheduledTask(String) }",
                        "fn f(e: Event) { match e { RunScheduledTask(_) => (), _ => () } }",
                        "use emby_core::state::FsEventKind::RunScheduledTask as TaskEvt;",
                        "pub use emby_core::state::FsEventKind::RunScheduledTask;",
                        "fn f() { let _ = FsEventKind::RunScheduledTask(key); }",
                        "#[cfg(test)] fn f() { let _ = Event::RunScheduledTask(key); }",
                    ))

    def test_w1_task_queue_rejects_filesystem_sender(self) -> None:
        tasks = f"{APP}/src/tasks"
        self.write(f"{APP}/src/lib.rs", "mod tasks;")
        self.write(f"{tasks}/mod.rs", "mod service;\n#[cfg(test)]\nmod pg19;")
        fill = "fn fill(state: &AppState) { let _ = state.fs_event_tx.try_send(event); }"
        self.write(APP_PG19_TESTS, "use emby_core::state::{FsEvent, FsEventKind};\n" + fill)
        self.write(f"{tasks}/service.rs", "fn dispatch(tx: Tx) { let _ = tx.try_send(cmd); }")
        self.assert_clean()

        snippets = (
            fill,
            "fn f(state: AppState) { let AppState { fs_event_tx, .. } = state; }",
            "struct Queue { fs_event_tx: Tx }",
            "fn f(fs_event_tx: Tx) { enqueue(fs_event_tx); }",
            "fn f(state: &AppState) { enqueue(&state.fs_event_tx); }",
            "fn fs_event_tx() -> Tx { todo!() }",
            "fn f(_: FsEvent) {}",
            "fn f(_: emby_core::state::FsEventKind) {}",
            "use emby_core::state::{FsEvent as Event};",
            "pub use emby_core::state::{FsEventKind as Kind};",
        )
        gates = ("", "#[cfg(not(test))]\n", "#[cfg(any(test, unix))]\n")
        self.assert_forbidden_rust(
            f"{tasks}/service.rs", (gate + source for gate in gates for source in snippets)
        )
        # The pg19 filename alone must never exempt a production module.
        for gate in gates:
            with self.subTest(module="pg19", gate=gate):
                self.write(f"{tasks}/mod.rs", f"{gate}mod pg19;")
                self.assert_w1_rejected(APP_PG19_TESTS)

    def assert_rejected_edits(self, path: str, edits: Iterable[tuple[str, str]]) -> None:
        """Check independent changes against one known-good file."""
        original = (self.root / path).read_text(encoding="utf-8")
        self.assert_clean()
        for before, after in edits:
            with self.subTest(path=path, before=before, after=after):
                self.assertEqual(original.count(before), 1, before)
                changed = original.replace(before, after)
                if path.endswith(".toml"):
                    tomllib.loads(changed)
                self.write(path, changed)
                self.assert_w1_rejected(path)
        (self.root / path).write_text(original, encoding="utf-8")

    def write_media_manifest(self) -> None:
        self.write(f"{MEDIA}/Cargo.toml", f"""[package]
name = "emby-media"
version = "0.1.0"

{MEDIA_PROBE}""")

    def test_w1_media_requires_optional_native_probe_feature(self) -> None:
        self.write_media_manifest()
        self.write("Cargo.toml", """[workspace.dependencies]
bindings = { package = "ffmpeg-sys-next", version = "9.0.0" }
player = { package = "emby-media", path = "crates/emby-media" }""")
        path = f"{MEDIA}/Cargo.toml"
        native = 'native-probe = ["dep:ffmpeg-sys-next"]'
        static = 'ffmpeg-static = ["native-probe", "ffmpeg-sys-next/static"]'
        self.assert_rejected_edits(path, (
            ("optional = true", ""),
            ("optional = true", "optional = false"),
            (FFMPEG_BINDINGS, '[dependencies]\nffmpeg-sys-next = "9.0.0"'),
            ("default = []", 'default = ["native-probe"]'),
            ("default = []", 'default = ["ffmpeg-static"]'),
            ("default = []", 'default = ["dep:ffmpeg-sys-next"]'),
            ("default = []", 'default = ["other"]\nother = []'),
            (native, ""),
            (native, "native-probe = []"),
            (static, ""),
            (static, 'ffmpeg-static = ["ffmpeg-sys-next/static"]'),
            (static, 'ffmpeg-static = ["native-probe"]'),
        ))

        # Leave the optional dependency intact so an extra non-optional entry
        # cannot be caught merely by checking for a missing optional binding.
        original = (self.root / path).read_text(encoding="utf-8")
        for table in (
            "dependencies", "dev-dependencies", "build-dependencies",
            "target.'cfg(unix)'.dependencies",
        ):
            declarations = [
                'sys = { package = "ffmpeg-sys-next", version = "9.0.0" }',
                "bindings.workspace = true",
            ]
            if table != "dependencies":
                declarations.append('ffmpeg-sys-next = "9.0.0"')
            for declaration in declarations:
                with self.subTest(table=table, dependency=declaration):
                    source = original + f"\n[{table}]\n{declaration}"
                    tomllib.loads(source)
                    self.write(path, source)
                    self.assert_w1_rejected(path)
        self.write(path, original)

        for crate in ("emby-app", "emby-api", "emby-core"):
            path = f"crates/{crate}/Cargo.toml"
            header = f'[package]\nname = "{crate}"\nversion = "0.1.0"\n[dependencies]\n'
            self.write(path, header)
            self.assert_clean()
            for feature in ("native-probe", "ffmpeg-static"):
                for dependency in (
                    f'emby-media = {{ path = "../emby-media", features = ["{feature}"] }}',
                    f'player = {{ workspace = true, features = ["{feature}"] }}',
                    f'player.workspace = true\n[features]\nprobe = ["player/{feature}"]',
                ):
                    with self.subTest(crate=crate, dependency=dependency):
                        self.write(path, header + dependency)
                        self.assert_w1_rejected(path)
            for dependency in ('ffmpeg-sys-next = "9.0.0"', "bindings.workspace = true"):
                with self.subTest(crate=crate, dependency=dependency):
                    self.write(path, header + dependency)
                    self.assert_w1_rejected(path)
            self.write(path, header)

    def test_w1_native_ffi_requires_positive_feature_gate(self) -> None:
        self.write_media_manifest()
        src = f"{MEDIA}/src"
        lib = f"{src}/lib.rs"
        feature = 'feature = "native-probe"'
        references = (
            "fn probe(_: *mut ffmpeg_sys_next::AVFormatContext) {}",
            "use ffmpeg_sys_next;",
            "use ffmpeg_sys_next as ffi;",
            "pub use ffmpeg_sys_next::AVCodec;",
            "extern crate ffmpeg_sys_next;",
            "extern crate ffmpeg_sys_next as ffi;",
        )
        for reference in references:
            for cfg in (feature, f"all(unix, {feature})", f"all(test, {feature})"):
                with self.subTest(allowed=cfg, reference=reference):
                    self.write(lib, f"#[cfg({cfg})]\n{reference}")
                    self.assert_clean()
            for cfg in ("", f"not({feature})", f"any(test, {feature})", "test", f"any(unix, {feature})"):
                with self.subTest(forbidden=cfg, reference=reference):
                    gate = f"#[cfg({cfg})]\n" if cfg else ""
                    self.write(lib, gate + reference)
                    self.assert_w1_rejected(lib)

        # A feature on one item does not guard its next sibling.
        with self.subTest(case="ungated sibling"):
            self.write(lib, f"#[cfg({feature})]\nmod enabled {{}}\nuse ffmpeg_sys_next;")
            self.assert_w1_rejected(lib)

        parent = f"#[cfg({feature})]\nmod native;"
        native = f"{src}/native.rs"
        nested = f"{src}/native/codec.rs"
        self.write(lib, parent)
        self.write(native, "mod codec;")
        for reference in references:
            with self.subTest(inherited=reference):
                self.write(nested, reference)
                self.assert_clean()
        for cfg in ("", "#[cfg(test)]", f"#[cfg(any(unix, {feature}))]"):
            with self.subTest(ungated_parent=cfg):
                self.write(lib, f"{cfg}\nmod native;")
                self.assert_w1_rejected(nested)

        # Reach the same physical file through a second declaration. Try both
        # orders so a traversal cannot trust only the first route it visits.
        self.write(lib, parent)
        self.write(nested, "")
        self.write(native, "use ffmpeg_sys_next as ffi;")
        self.write(f"{src}/fallback.rs", "")
        self.assert_clean()
        for other in (
            '#[path = "native.rs"] mod fallback;',
            '#[cfg_attr(not(feature = "native-probe"), path = "native.rs")] mod fallback;',
        ):
            for declarations in ((parent, other), (other, parent)):
                with self.subTest(declarations=declarations):
                    self.write(lib, "\n".join(declarations))
                    self.assert_w1_rejected(native)

    def test_w1_server_forwards_native_probe_and_static_linking(self) -> None:
        self.write_media_manifest()
        manifest = f"{SERVER}/Cargo.toml"
        self.write(manifest, f"""[package]
name = "linlang-server"
version = "0.1.0"
{SERVER_TARGETS}
[dependencies]
emby-media = {{ path = "../emby-media" }}""")
        allocator = "#[global_allocator]\nstatic GLOBAL: std::alloc::System = std::alloc::System;"
        conf = '#[unsafe(export_name = "malloc_conf")]\nstatic CONFIG: usize = 0;'
        apple = '#[unsafe(export_name = "_rjem_malloc_conf")]\nstatic APPLE: usize = 0;'
        self.write(f"{SERVER}/src/main.rs", f"""mod scanner_service;
mod workers;
{allocator}
{conf}
{apple}
fn main() {{}}""")
        self.write(SCANNER_SERVICE, "")
        self.write(f"{SERVER}/src/workers.rs", "")
        lib = f"{SERVER}/src/lib.rs"
        wiring = f"{SERVER}/src/wiring.rs"
        self.write(lib, "pub mod wiring;")
        self.write(wiring, "pub fn build_task_wiring() {}")
        static = 'ffmpeg-static = ["native-probe", "emby-media/ffmpeg-static"]'
        self.assert_rejected_edits(manifest, (
            ('default = ["native-probe"]', "default = []"),
            ('native-probe = ["emby-media/native-probe"]', "native-probe = []"),
            (static, 'ffmpeg-static = ["emby-media/ffmpeg-static"]'),
            (static, 'ffmpeg-static = ["native-probe"]'),
            ('path = "../emby-media"', 'path = "../emby-media", features = ["native-probe"]'),
            ('path = "../emby-media"', 'path = "../emby-media", features = ["ffmpeg-static"]'),
        ))
        for path in (lib, wiring):
            original = (self.root / path).read_text(encoding="utf-8")
            for source in (
                allocator, conf, apple,
                "#[unsafe(no_mangle)] static malloc_conf: usize = 0;",
                "#[unsafe(no_mangle)] static _rjem_malloc_conf: usize = 0;",
                "pub mod scanner_service;",
                "pub mod workers;",
                "pub mod task_adapters;",
                "pub use crate::scanner_service;",
                "pub use crate::{workers as background};",
            ):
                with self.subTest(path=path, source=source):
                    self.write(path, original + source)
                    self.assert_w1_rejected(path)
            self.write(path, original)

    def write_w1_delivery(self) -> None:
        self.write_b15_workspace(baseline=True)
        for path in (DOCKERFILE, RELEASE_WORKFLOW):
            self.write(path, (self.guard.ROOT / path).read_text(encoding="utf-8"))
        self.write(CI_WORKFLOW, """on: [push, pull_request]
jobs:
  verify:
    runs-on: ubuntu-24.04
    steps:
      - run: sudo apt-get install libavcodec-dev libavformat-dev libavutil-dev
      - run: cargo test --workspace --locked
  without-ffmpeg:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v4
      - name: Test standalone crates
        run: |
          cargo test -p emby-cover-render --locked
          cargo test -p emby-media --no-default-features --locked""")
        self.assert_clean()

    def test_w1_docker_requires_both_server_targets(self) -> None:
        self.write_w1_delivery()
        original = (self.root / DOCKERFILE).read_text(encoding="utf-8")
        for target in (
            f"{SERVER}/src/lib.rs", f"{SERVER}/src/main.rs", "tests/integration.rs",
            "crates/emby-cover-render/src/lib.rs",
        ):
            stubs = [line for line in original.splitlines(keepends=True) if f"> {target}" in line]
            self.assertEqual(len(stubs), 1, target)
            without = original.replace(stubs[0], "")
            anchor = "COPY crates ./crates" if "COPY crates ./crates" in original else "COPY . ."
            for case, source in (
                ("missing", without),
                ("late", without.replace(anchor, f'RUN echo "" > {target}\n{anchor}')),
            ):
                with self.subTest(target=target, case=case):
                    self.write(DOCKERFILE, source)
                    output = self.b15_failure()
                    self.assertIn(DOCKER_RULE, output)
                    self.assertIn(target, output)

    def test_w1_release_and_docker_builds_enable_native_probe(self) -> None:
        self.write_w1_delivery()
        flag = " --features native-probe"
        for path, count in ((DOCKERFILE, 4), (RELEASE_WORKFLOW, 1)):
            original = (self.root / path).read_text(encoding="utf-8")
            # Keep all other invocations intact, including the same profile in
            # the other Docker layer. One correct command cannot cover another.
            builds = [line for line in original.splitlines() if "cargo build " in line]
            self.assertEqual(len(builds), count, path)
            self.assertEqual(sum("--release" in line for line in builds), 2 if count == 4 else 1)
            for line in builds:
                self.assertIn("--locked --package linlang-server --bin linlang-server", line)
                self.assertIn(flag, line)
            self.assert_rejected_edits(path, (
                (line, line.replace(flag, replacement))
                for line in builds for replacement in ("", " --no-default-features")
            ))

        docker_src = (self.root / DOCKERFILE).read_text(encoding="utf-8")
        anchor = "COPY crates ./crates" if "COPY crates ./crates" in docker_src else "COPY . ."
        self.assert_rejected_edits(DOCKERFILE, (
            (anchor, f"{anchor}\nRUN cd /tmp/ffmpeg && ./configure --prefix=/opt/ffmpeg && make -j4"),
            (anchor, f"{anchor}\nRUN make -C /tmp/FFmpeg install"),
        ))
        cover = "cargo test -p emby-cover-render --locked"
        media = "cargo test -p emby-media --no-default-features --locked"
        job = "  without-ffmpeg:\n"
        step = "      - name: Test standalone crates\n"
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        isolated = workflow[workflow.index(job):]
        edits = [
            (isolated, ""),
            (job, job + "    if: github.event_name == 'push'\n"),
            (step, step + "        if: false\n"),
            (media, media.replace(" --no-default-features", "")),
            (media, media + " --features native-probe"),
            (media, "true\n  other:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: " + media),
        ]
        for command in (cover, media):
            for replacement in ("true", f"echo '{command}'", command.replace(" --locked", "")):
                edits.append((command, replacement))
        for package in ("libavcodec-dev", "libavformat-dev", "libavutil-dev"):
            edits.append((step, f"      - run: sudo apt-get install -y {package}\n{step}"))
        for key in ("PKG_CONFIG_LIBDIR", "BINDGEN_EXTRA_CLANG_ARGS"):
            edits.extend((
                ("jobs:\n", f"env:\n  {key}: /opt/ffmpeg\njobs:\n"),
                (job, job + f"    env:\n      {key}: /opt/ffmpeg\n"),
                (step, step + f"        env:\n          {key}: /opt/ffmpeg\n"),
            ))
        self.assert_rejected_edits(CI_WORKFLOW, edits)

    def test_w1_server_builds_reject_single_arm_feature_drift(self) -> None:
        self.write_w1_delivery()
        flag = "--features native-probe"
        for path, count in ((DOCKERFILE, 4), (RELEASE_WORKFLOW, 1)):
            source = (self.root / path).read_text(encoding="utf-8")
            builds = [line for line in source.splitlines() if "cargo build " in line]
            self.assertEqual(len(builds), count)
            for index, line in enumerate(builds):
                self.assertEqual(source.count(line), 1)
                self.assertEqual(line.count(flag), 1)
                for replacement in (
                    "--features native-probe,ffmpeg-static",
                    '--features "native-probe ffmpeg-static"',
                    "--features native-probe --features ffmpeg-static",
                    "--features native-probe,emby-media/ffmpeg-static",
                    "--features native-probe --features emby-media/ffmpeg-static",
                    "--features=native-probe,ffmpeg-sys-next/static",
                    "--features native-probe -F unexpected",
                    "--features native-probe -Fffmpeg-static",
                    "--all-features",
                    "--features native-probe --all-features",
                ):
                    with self.subTest(path=path, arm=index, features=replacement):
                        self.write(path, source.replace(line, line.replace(flag, replacement)))
                        errors = list(self.guard.delivery_violations(self.root))
                        self.assertTrue(any(p == self.root / path and rule == "b15-native-build"
                                            for p, _, rule, _ in errors), errors)
                        self.assertTrue(any("Docker and Release" in msg for *_, msg in errors), errors)
            self.write(path, source)

    def test_w1_server_builds_require_exact_production_features_even_when_aligned(self) -> None:
        self.write_w1_delivery()
        flag = "--features native-probe"
        for path, equivalent in ((DOCKERFILE, "-F native-probe"), (RELEASE_WORKFLOW, "--features=native-probe")):
            source = (self.root / path).read_text(encoding="utf-8")
            self.write(path, source.replace(flag, equivalent))
        self.assert_clean()
        for path in (DOCKERFILE, RELEASE_WORKFLOW):
            source = (self.root / path).read_text(encoding="utf-8")
            self.write(path, source.replace("native-probe", "native-probe,ffmpeg-static"))
        errors = list(self.guard.delivery_violations(self.root))
        self.assertCountEqual(
            [p for p, _, rule, _ in errors if rule == "b15-native-build"],
            [self.root / DOCKERFILE] * 4 + [self.root / RELEASE_WORKFLOW],
        )

    def write_w1_pg19_destinations(self, ledger: dict) -> None:
        """Keep Rust registration, the ledger and CI in sync even for invalid migrations."""
        destinations = [dest for test in ledger["tests"] for dest in test["destinations"]]
        destinations.extend(ledger["additional_tests"])
        for package, prefix, path in (
            ("linlang-server", "tests::", SERVER_TESTS),
            ("emby-app", "tasks::pg19::", APP_PG19_TESTS),
        ):
            self.write(path, "\n\n".join(
                pg19_test(dest["test"].removeprefix(prefix)) for dest in destinations
                if dest["package"] == package and dest["test"].startswith(prefix)
            ))
        self.write_pg19_config(ledger)

    def check_w1_workspace_edges(self, snapshot: dict) -> None:
        self.assertEqual(len(snapshot["production_packages"]), 16)
        self.assertEqual(len(snapshot["production_edges"]), 48)
        self.assertCountEqual(map(tuple, snapshot["production_edges"]), W0_PRODUCTION_EDGES)
        integration = "emby-integration-tests"
        self.assertCountEqual(snapshot["test_packages"][integration], W0_TEST_DEPENDENCIES)
        for member, dependency in ((APP, "emby-cover-render"), ("tests", "linlang-server")):
            path = self.root / member / "Cargo.toml"
            original = path.read_text(encoding="utf-8")
            missing = deepcopy(snapshot)
            if member == APP:
                missing["production_edges"].remove(["emby-app", dependency])
            else:
                missing["test_packages"][integration].remove(dependency)
            with self.subTest(missing_baseline_edge=dependency):
                self.write(B15_BASELINE, json.dumps(missing))
                self.assert_w1_rejected(B15_BASELINE)
            self.write(B15_BASELINE, json.dumps(snapshot))
            with self.subTest(missing_manifest_edge=dependency):
                lines = [line for line in original.splitlines() if not line.startswith(dependency + " =")]
                self.write(f"{member}/Cargo.toml", "\n".join(lines))
                self.b15_failure()
            path.write_text(original, encoding="utf-8")

    def test_w1_migrated_pg_tests_require_application_ci_filter(self) -> None:
        ledger = self.write_pg19_workspace()
        snapshot = json.loads((self.root / B15_BASELINE).read_text(encoding="utf-8"))
        # Test the wave lock separately. Exercise the semantic checks with the
        # writer's schema so a schema error cannot satisfy every negative case.
        ledger["wave"] = snapshot["wave"]
        with self.subTest(case="baseline writer"):
            self.assertEqual(snapshot["wave"], "W5")

        self.write(f"{APP}/src/lib.rs", "mod tasks;")
        self.write(f"{APP}/src/tasks/mod.rs", "#[cfg(test)]\nmod pg19;")
        ledger["ci_groups"]["app"] = {
            "package": "emby-app", "database": "linlang_ci_app_test",
            "filter": "tasks::pg19::", "environment": "TEST_DATABASE_URL",
        }

        def app_test(name: str) -> dict:
            return {"package": "emby-app", "test": f"tasks::pg19::{name}", "ci_group": "app"}

        origins = {entry["origin_test"]: i for i, entry in enumerate(ledger["tests"])}
        migrated = [origins[name] for name in W1_MIGRATION_ORIGINS]
        for name in W1_MIGRATION_ORIGINS:
            ledger["tests"][origins[name]]["destinations"] = [app_test(name)]
        split = migrated[0]
        ledger["tests"][split]["destinations"].append(app_test("full_fs_queue_does_not_block_dispatch"))
        ledger["additional_tests"] = [
            dict(app_test("late_registration"), environment="TEST_DATABASE_URL", kind="pg19"),
        ]
        self.write_w1_pg19_destinations(ledger)
        self.assertEqual(len(self.guard.collect_ignored_pg_tests(self.root, "linlang-server")), 24)
        self.assertEqual(len(self.guard.collect_ignored_pg_tests(self.root, "emby-app")), 6)
        self.assert_clean()
        self.check_w1_workspace_edges(snapshot)

        with self.subTest(case="downgrade ledger"):
            self.write_pg19_config(dict(ledger, wave="W0"))
            self.assert_pg19_violation()
        self.write_pg19_config(ledger)
        with self.subTest(case="downgrade baseline"):
            self.write(B15_BASELINE, json.dumps(dict(snapshot, wave="W0")))
            self.assert_w1_rejected(B15_BASELINE)
        for section, key, wave in (
            ("state_uses", "emby-app / tasks::service / db / AppState / db", "W2"),
            ("route_edges", "items / images / load", "W3"),
        ):
            with self.subTest(residual=section):
                changed = deepcopy(snapshot)
                changed[section][key] = {"count": 1, "wave": wave}
                self.write(B15_BASELINE, json.dumps(changed))
                self.assert_w1_rejected(B15_BASELINE)
                changed[section][key]["wave"] = "W1"
                self.write(B15_BASELINE, json.dumps(changed))
                self.assert_w1_rejected(B15_BASELINE)
        self.write(B15_BASELINE, json.dumps(snapshot))

        # Swapping ownership preserves all counts, registered tests and filters.
        retained = origins["graceful_shutdown_flushes_buffered_playback_progress_and_activity"]
        for index in migrated:
            with self.subTest(wrong_owner=ledger["tests"][index]["origin_test"]):
                changed = deepcopy(ledger)
                task, server = changed["tests"][index], changed["tests"][retained]
                task["destinations"], server["destinations"] = server["destinations"], task["destinations"]
                self.write_pg19_config(changed)
                self.assert_pg19_violation()

        with self.subTest(case="only four migrated destinations"):
            changed = deepcopy(ledger)
            extra = changed["tests"][split]["destinations"].pop()
            changed["additional_tests"].append(dict(extra, environment="TEST_DATABASE_URL", kind="pg19"))
            self.write_pg19_config(changed)
            self.assert_pg19_violation()

        for count in (23, 25):
            with self.subTest(server_count=count):
                changed = deepcopy(ledger)
                entry = changed["tests"][retained]
                if count == 23:
                    entry["destinations"] = [app_test(entry["origin_test"])]
                else:
                    entry["destinations"].append({
                        "package": "linlang-server", "test": "tests::extra_flush", "ci_group": "server",
                    })
                self.write_w1_pg19_destinations(changed)
                self.assertEqual(len(self.guard.collect_ignored_pg_tests(self.root, "linlang-server")), count)
                self.assert_pg19_violation()

        self.write_w1_pg19_destinations(ledger)
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        self.assert_clean()
        for selector in (None, "", "tasks::", "tasks::pg19::startup"):
            with self.subTest(ledger_and_ci_filter=selector):
                changed = deepcopy(ledger)
                changed["ci_groups"]["app"]["filter"] = selector
                self.write_pg19_config(changed)
                self.assert_pg19_violation()
        with self.subTest(case="missing ledger filter"):
            changed = deepcopy(ledger)
            del changed["ci_groups"]["app"]["filter"]
            self.write(PG19_LEDGER, json.dumps(changed))
            self.write(CI_WORKFLOW, workflow)
            self.assert_pg19_violation()

        self.write_pg19_config(ledger)
        command = "cargo test --package emby-app --locked tasks::pg19:: -- --ignored"
        self.assertEqual(workflow.count(command), 1)
        unfiltered = "cargo test -p emby-app -- --ignored"
        for replacement in (
            "true",
            unfiltered,
            command.replace("tasks::pg19::", "''"),
            command.replace("tasks::pg19::", "tasks::pg19::startup"),
            command + "\n          " + unfiltered,
            command + f" --skip {STARTUP_ORIGIN}",
            command + " --skip late_registration",
        ):
            with self.subTest(ci_command=replacement):
                self.write(CI_WORKFLOW, workflow.replace(command, replacement))
                self.assert_pg19_violation()

    def test_archive_edge_is_required_and_future_test_edge_needs_a_snapshot(self) -> None:
        self.write_b15_workspace(baseline=True)
        manifest = f"{APP}/Cargo.toml"
        original = (self.root / manifest).read_text(encoding="utf-8")
        self.write(manifest, "\n".join(
            line for line in original.splitlines() if not line.startswith("emby-archive ")
        ))
        self.assertIn("emby-archive", self.b15_failure())
        self.write(manifest, original)
        self.append_fixture("tests/Cargo.toml", 'emby-archive = { path = "../crates/emby-archive" }')
        self.assertIn("b15-baseline", self.b15_failure())
        self.write_b15_baseline()
        self.assert_clean()

    def test_b15_resolves_workspace_alias_target_and_optional_edges(self) -> None:
        self.write_b15_workspace()
        self.append_fixture("Cargo.toml", """database = { package = "emby-db", version = "0.1.0" }
scan = { path = "crates/emby-scanner" }
unused = { package = "emby-metadata", path = "crates/emby-metadata" }""")
        source = "emby-clouddrive"
        path = f"crates/{source}/Cargo.toml"
        original = W0_PRODUCTION_EDGES | {
            ("emby-integration-tests", target) for target in W0_TEST_DEPENDENCIES
        }
        self.assertEqual(self.guard.workspace_edges(self.root), original)
        self.write_b15_baseline()
        first = self.append_fixture(path, """\
media = { package = "emby-media", path = "../emby-media", optional = true }
database = { workspace = true }
scan = { workspace = true }
[target.'cfg(unix)'.build-dependencies]
alias = { package = "emby-app", path = "../emby-app" }""")
        targets = {0: "emby-media", 1: "emby-db", 2: "emby-scanner", 4: "emby-app"}
        packages = self.guard.workspace_packages(self.root)
        self.assertEqual(set(packages), {*W0_DEPENDENCIES, "emby-integration-tests"})
        self.assertEqual(
            self.guard.workspace_edges(self.root),
            original | {(source, target) for target in targets.values()},
        )
        output = self.b15_failure()
        for offset, target in targets.items():
            with self.subTest(target=target):
                self.assertEqual(packages[target], self.root / "crates" / target)
                self.assert_b15_diagnostic(
                    output, path, first + offset, "b15-dependency", source, target
                )

    def test_b15_resolves_path_package_name_instead_of_directory_name(self) -> None:
        self.write_b15_workspace()
        packages = self.guard.workspace_packages(self.root)
        self.assertEqual(packages["linlang-server"], self.root / "crates/emby-server")
        self.assertNotIn("emby-server", packages)
        self.append_fixture("Cargo.toml", 'server = { path = "crates/emby-server" }')
        self.write_b15_baseline()
        path = "crates/emby-core/Cargo.toml"
        manifest = (self.root / path).read_text(encoding="utf-8")
        line = manifest.count("\n") + 1
        for declaration in (
            'emby-server = { path = "../emby-server" }',
            "server = { workspace = true }",
        ):
            with self.subTest(declaration=declaration):
                self.write(path, manifest + declaration)
                edges = self.guard.workspace_edges(self.root)
                self.assertEqual(
                    {target for pkg, target in edges if pkg == "emby-core"},
                    {"linlang-server"},
                )
                self.assert_b15_diagnostic(
                    self.b15_failure(), path, line, "b15-dependency", "emby-core", "linlang-server"
                )

    def test_b15_rejects_unknown_production_member(self) -> None:
        self.write_b15_workspace(baseline=True)
        workspace = (self.root / "Cargo.toml").read_text(encoding="utf-8")
        self.write("Cargo.toml", workspace.replace('"tests"', '"crates/emby-mystery", "tests"'))
        path = "crates/emby-mystery/Cargo.toml"
        self.write(path, '[package]\nname = "emby-mystery"\nversion = "0.1.0"')
        self.write("crates/emby-mystery/src/lib.rs", "")
        self.assert_b15_diagnostic(self.b15_failure(), path, 2, "b15-workspace-member", "emby-mystery")

    def test_b15_discovers_implicit_workspace_members_and_respects_exclusions(self) -> None:
        self.write_b15_workspace(baseline=True)
        implicit = {"emby-sneaky", "emby-hidden", "emby-inherited"}
        outside = {"excluded-tool", "nested-tool"}
        for name in implicit | outside:
            self.write(f"crates/{name}/Cargo.toml", f"""[package]
name = "{name}"
version = "0.1.0"
[dependencies]""")
            self.write(f"crates/{name}/src/lib.rs", "")
        self.append_fixture("crates/nested-tool/Cargo.toml", "[workspace]")
        workspace = (self.root / "Cargo.toml").read_text(encoding="utf-8")
        self.write("Cargo.toml", workspace.replace("[workspace.dependencies]", """\
exclude = ["crates/excluded-tool"]
[workspace.dependencies]
shared = { package = "emby-inherited", path = "crates/emby-inherited" }"""))
        core = "crates/emby-core/Cargo.toml"
        self.append_fixture(core, """excluded-tool = { path = "../excluded-tool" }
nested-tool = { path = "../nested-tool" }""")
        hidden = self.append_fixture(
            "crates/emby-sneaky/Cargo.toml", 'emby-hidden = { path = "../emby-hidden" }'
        )
        # The implicit crates are still unreachable from any member.
        self.assert_clean()
        first = self.append_fixture(core, """emby-sneaky = { path = "../emby-sneaky" }
shared = { workspace = true }""")
        packages = self.guard.workspace_packages(self.root)
        edges = self.guard.workspace_edges(self.root)
        status, output = self.run_guard()
        for name in outside:
            self.assertNotIn(name, packages)
            self.assertNotIn(("emby-core", name), edges)
            self.assertNotIn(name, output)
        self.assertEqual(set(packages), {*W0_DEPENDENCIES, "emby-integration-tests", *implicit})
        self.assertEqual(status, 1, output)
        for source, target, line in (
            ("emby-core", "emby-sneaky", first),
            ("emby-sneaky", "emby-hidden", hidden),
            ("emby-core", "emby-inherited", first + 1),
        ):
            with self.subTest(target=target):
                self.assertEqual(packages[target], self.root / "crates" / target)
                self.assertIn((source, target), edges)
                self.assert_b15_diagnostic(
                    output, f"crates/{target}/Cargo.toml", 2, "b15-workspace-member", target
                )
                self.assert_b15_diagnostic(
                    output, f"crates/{source}/Cargo.toml", line, "b15-dependency", source, target
                )

    def test_b15_rejects_reverse_test_dependency(self) -> None:
        self.write_b15_workspace(baseline=True)
        target = "emby-integration-tests"
        self.assertEqual(self.guard.workspace_packages(self.root)[target], self.root / "tests")
        for source, declaration in (
            ("emby-core", 'suite = { path = "../../tests" }'),
            ("emby-db", """[dev-dependencies]
suite = { package = "emby-integration-tests", path = "../../tests" }"""),
        ):
            with self.subTest(source=source):
                path = f"crates/{source}/Cargo.toml"
                line = self.append_fixture(path, declaration) + declaration.count("\n")
                self.assertIn((source, target), self.guard.workspace_edges(self.root))
                self.assert_b15_diagnostic(
                    self.b15_failure(), path, line, "b15-dependency", source, target
                )

    def test_b15_rejects_clouddrive_dependency_on_dto(self) -> None:
        self.write_b15_workspace(baseline=True)
        path = "crates/emby-clouddrive/Cargo.toml"
        line = self.append_fixture(path, 'emby-dto = { path = "../emby-dto" }')
        self.assert_b15_diagnostic(
            self.b15_failure(), path, line, "b15-dependency", "emby-clouddrive", "emby-dto"
        )

    def test_b15_rejects_production_dependency_on_server(self) -> None:
        self.write_b15_workspace(baseline=True)
        path = "crates/emby-core/Cargo.toml"
        first = self.append_fixture(path, """[dev-dependencies]
server = { package = "linlang-server", path = "../emby-server" }""")
        self.assert_b15_diagnostic(
            self.b15_failure(), path, first + 1, "b15-dependency", "emby-core", "linlang-server"
        )

    def test_b15_detects_dependency_cycle_with_full_path(self) -> None:
        cycles = self.guard.dependency_cycles({("a", "b"), ("b", "c"), ("c", "a")})
        self.assertEqual(cycles, [["a", "b", "c", "a"]])
        self.write_b15_workspace(baseline=True)
        self.append_fixture("crates/emby-core/Cargo.toml", 'emby-db = { path = "../emby-db" }')
        self.assertRegex(
            self.b15_failure(),
            r"(?m)^.*Cargo\.toml:\d+: b15-dependency-cycle: .*emby-core -> emby-db -> emby-core",
        )

    def write_legacy_state(self):
        self.write(f"{APP}/src/runtime/mod.rs", "pub struct AppState { pub db: u32, pub config: u32, epoch:u32 }")
        self.write(f"{API}/src/state/mod.rs", "use emby_app::runtime::AppState; pub struct ApiState { pub inner:AppState, pub sessions:u32, secret:u32 }")

    def test_w5_rejects_global_state_and_deref_even_when_rewriting_snapshot(self):
        self.write_b15_workspace(baseline=True)
        self.write_legacy_state()
        self.append_fixture(f"{API}/src/state/mod.rs", "impl std::ops::Deref for ApiState { type Target=AppState; fn deref(&self)->&AppState {&self.inner} }")
        path = f"{ROUTES}/items/mod.rs"
        self.write(path, """use crate::state::ApiState;
fn direct(state: &AppState) { let _ = state.config; }
fn via_deref(state: &ApiState) { let _ = state.db; }
fn explicit(state: &ApiState) { let _ = state.inner.config; }
fn sessions(state: &ApiState) { let _ = state.sessions; }""")
        uses = self.guard.collect_state_uses(self.root)
        for access in ("direct / AppState / config", "via_deref / AppState / db",
                       "explicit / AppState / config", "sessions / ApiState / sessions"):
            self.assertEqual(uses[f"emby-api / routes::items / {access}"], 1)
        baseline = self.root / B15_BASELINE
        saved = baseline.read_bytes()
        for write in (False, True):
            issues = list(self.guard.b15_violations(self.root, write_baseline=write))
            self.assertTrue(any(rule == "b15-composition" and "ApiState" in message for _, _, rule, message in issues))
            self.assertEqual(baseline.read_bytes(), saved)

    def test_b15_state_uses_resolve_imported_and_local_type_aliases(self) -> None:
        self.write_b15_workspace(baseline=True)
        self.write_legacy_state()
        path = f"{ROUTES}/items/mod.rs"
        self.write(path, """use emby_app::runtime::AppState as S;
fn load(s: &S) { let _ = &s.db; }
use emby_app::runtime::{AppState as Shared};
use crate::state::{ApiState as Web};
fn grouped(State(w): State<Web>, sh: &Shared) {
    let _ = w.sessions;
    let _ = w.db;
    let _ = sh.config;
}
type AliasState = Shared;
struct Holder { inner_s: AliasState }
fn via_holder(h: &Holder) { let _ = h.inner_s.db; }
fn scoped() {
    use emby_app::runtime::AppState as LocalState;
    fn inner(s: &LocalState) { let _ = s.db; }
    let (a, _, _) = LocalState::new();
    let _ = a.config;
}""")
        expected = {
            2: "load / AppState / db",
            6: "grouped / ApiState / sessions",
            7: "grouped / AppState / db",
            8: "grouped / AppState / config",
            12: "via_holder / AppState / db",
            15: "inner / AppState / db",
            17: "scoped / AppState / config",
        }
        prefix = "emby-api / routes::items / "
        uses = self.guard.collect_state_uses(self.root)
        status, output = self.run_guard()
        self.assertEqual(uses, {prefix + key: 1 for key in expected.values()})
        self.assertEqual(status, 1, output)
        self.assertIn("b15-composition", output)

    def test_b15_route_edges_resolve_super_grouped_imports_and_reexports(self) -> None:
        self.write_b15_workspace(baseline=True)
        path = f"{ROUTES}/sessions/mod.rs"
        nested = f"{ROUTES}/sessions/detail.rs"
        self.write(path, """mod detail;
use super::images as img;
use crate::routes::{items::load, taxonomy::{self, tag as t}};
pub use crate::routes::images::save_remote_image;
pub(super) use super::library::stable_tag;
fn show() {
    crate::routes::items::lookup();
    super::images::thumbnail();
    img::helper();
    taxonomy::search();
}""")
        self.write(nested, "fn cover() { super::super::images::cover(); }")
        expected = {
            "sessions / items / load": (path, 3),
            "sessions / taxonomy / tag": (path, 3),
            "sessions / images / save_remote_image": (path, 4),
            "sessions / library / stable_tag": (path, 5),
            "sessions / items / lookup": (path, 7),
            "sessions / images / thumbnail": (path, 8),
            "sessions / images / helper": (path, 9),
            "sessions / taxonomy / search": (path, 10),
            "sessions / images / cover": (nested, 1),
        }
        self.assertEqual(self.guard.collect_route_edges(self.root), {key: 1 for key in expected})
        output = self.b15_failure()
        for key, (file, line) in expected.items():
            with self.subTest(key=key):
                self.assert_b15_diagnostic(output, file, line, "b15-route-edge", key)

    def test_b15_counts_scope_import_and_three_calls_until_moved_to_shared_access(self) -> None:
        self.write_b15_workspace()
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        path = f"{ROUTES}/sessions/mod.rs"
        calls = """
fn report() { require_user_scope(); }
fn progress() { require_user_scope(); }
fn stop() { require_user_scope(); }"""
        self.write(path, "use crate::routes::users::require_user_scope;" + calls)
        self.assertEqual(
            self.guard.collect_route_edges(self.root),
            {"sessions / users / require_user_scope": 4},
        )
        self.write(path, "use crate::access::require_user_scope;" + calls)
        self.assertEqual(self.guard.collect_route_edges(self.root), {})

    def test_b15_route_edges_count_unqualified_and_renamed_calls(self) -> None:
        self.write_b15_workspace(baseline=True)
        path = f"{ROUTES}/sessions/mod.rs"
        self.write(path, """use crate::routes::library::{stable_tag, emby_date as format_date};
fn show() {
    stable_tag();
    format_date();
    format_date::<u8>();
}
mod child {
    use super::*;
    fn nested() { stable_tag(); }
}""")
        positive = self.guard.collect_route_edges(self.root)
        self.append_fixture(path, """fn unrelated(x: Other) {
    x.stable_tag();
    let format_date = || {};
    format_date();
}
fn local_def(stable_tag: i32) {}""")
        self.assertIn("b15-route-edge", self.b15_failure())
        before = self.guard.collect_route_edges(self.root)
        self.assertEqual(before, positive)

        first = self.append_fixture(path, """fn more() {
    stable_tag();
    format_date();
}""")
        after = self.guard.collect_route_edges(self.root)
        status, output = self.run_guard()
        tag = "sessions / library / stable_tag"
        date = "sessions / library / emby_date"
        # Each symbol starts with one import and two calls.
        self.assertEqual(before, {tag: 3, date: 3})
        self.assertEqual(after, {tag: 4, date: 4})
        self.assertEqual(status, 1, output)
        self.assertEqual(output.count(": b15-route-edge: "), 8, output)
        self.assert_b15_diagnostic(output, path, first + 1, "b15-route-edge", tag)
        self.assert_b15_diagnostic(output, path, first + 2, "b15-route-edge", date)

    def test_b15_route_edges_count_glob_imported_direct_functions(self) -> None:
        self.write_b15_workspace(baseline=True)
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", """pub fn require_user_scope() {}
fn internal_only() {}
struct UsersHelper;
impl UsersHelper { pub fn method_only() {} }""")
        path = f"{ROUTES}/sessions/mod.rs"
        glob = "sessions / users / *"
        key = "sessions / users / require_user_scope"
        self.write(path, "use crate::routes::users::*;")
        self.assertEqual(self.guard.collect_route_edges(self.root), {glob: 1})

        self.append_fixture(path, """fn first() {
    require_user_scope();
    internal_only();
    method_only();
}""")
        before = self.guard.collect_route_edges(self.root)
        self.assertIn("b15-route-edge", self.b15_failure())

        line = self.append_fixture(path, "fn second() { require_user_scope(); }")
        after = self.guard.collect_route_edges(self.root)
        status, output = self.run_guard()
        self.assertEqual(before, {glob: 1, key: 1})
        self.assertEqual(after, {glob: 1, key: 2})
        self.assertEqual(status, 1, output)
        self.assertEqual(output.count(": b15-route-edge: "), 3, output)
        self.assert_b15_diagnostic(output, path, line, "b15-route-edge", key)

    def test_b15_route_edges_separate_value_shadowing_from_module_paths(self) -> None:
        self.write_b15_workspace(baseline=True)
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        path = f"{ROUTES}/sessions/mod.rs"
        key = "sessions / users / require_user_scope"
        nested = """use crate::routes::users::require_user_scope as check;
fn by_block() {
    let check = || {};
    check();
    {
        use crate::routes::users::require_user_scope as check;
        check();
    }
    check();
}"""
        qualified = """use crate::routes::users;
fn by_param(users: i32) {
    let _ = users;
    users::require_user_scope();
}
fn by_let() {
    let users = 1;
    let _ = users;
    users::require_user_scope();
}
fn by_closure() {
    let _ = |users: i32| users::require_user_scope();
}"""
        for source, lines in ((nested, (1, 6, 7)), (qualified, (4, 9, 12))):
            self.write(path, source)
            edges = self.guard.collect_route_edges(self.root)
            status, output = self.run_guard()
            self.assertEqual(edges, {key: 3})
            self.assertEqual(status, 1, output)
            self.assertEqual(output.count(": b15-route-edge: "), 3, output)
            for line in lines:
                self.assert_b15_diagnostic(output, path, line, "b15-route-edge", key)

    def test_b15_route_edges_respect_conditional_pattern_scopes(self) -> None:
        self.write_b15_workspace(baseline=True)
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        path = f"{ROUTES}/sessions/mod.rs"
        key = "sessions / users / require_user_scope"
        imported = "use crate::routes::users::require_user_scope as check;"
        simple = """fn only_if(cb: Option<fn()>) {
    if let Some(check) = cb { check(); }"""
        self.write(path, imported + "\n" + simple + "\n}")
        before = self.guard.collect_route_edges(self.root)
        self.assertIn("b15-route-edge", self.b15_failure())

        self.write(path, imported + "\n" + simple + "\n    check();\n}")
        after = self.guard.collect_route_edges(self.root)
        output = self.b15_failure()
        self.assertEqual(output.count(": b15-route-edge: "), 2, output)
        self.assert_b15_diagnostic(output, path, 4, "b15-route-edge", key)

        self.write(path, imported + """
fn guarded(cb: Option<fn()>, mut iter: std::vec::IntoIter<fn()>) {
    if let Some(check) = cb {
        check();
    } else {
        check();
    }
    while let Some(check) = iter.next() {
        check();
    }
    if true && let Some(check) = cb {
        check();
    }
    check();
}""")
        self.assertEqual(self.guard.collect_route_edges(self.root), {key: 3})
        output = self.b15_failure()
        self.assertEqual(output.count(": b15-route-edge: "), 3, output)
        for line in (6, 14):
            self.assert_b15_diagnostic(output, path, line, "b15-route-edge", key)
        self.assertEqual(before, {key: 1})
        self.assertEqual(after, {key: 2})

        self.write(path, imported + """
fn by_for(callbacks: Vec<fn()>) {
    for check in callbacks { check(); }
    check();
}""")
        self.assertEqual(self.guard.collect_route_edges(self.root), {key: 2})
        output = self.b15_failure()
        for line in (1, 4):
            self.assert_b15_diagnostic(output, path, line, "b15-route-edge", key)

    def test_b15_route_edges_handle_block_valued_conditional_initializers(self) -> None:
        self.write_b15_workspace(baseline=True)
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        path = f"{ROUTES}/sessions/mod.rs"
        key = "sessions / users / require_user_scope"
        imported = "use crate::routes::users::require_user_scope as check;"
        self.write(path, imported)

        with self.subTest(case="loop_block"):
            self.write(path, imported + """
fn loop_block(mut iter: std::vec::IntoIter<fn()>) {
    while let Some(check) = { iter.next() } {
        check();
    }
}""")
            self.assertEqual(self.guard.collect_route_edges(self.root), {key: 1})
            self.assertIn("b15-route-edge", self.b15_failure())

        with self.subTest(case="init_call"):
            self.write(path, imported + """
fn init_call(cb: Option<fn()>) {
    if let Some(check) = { check(); cb } {
        let _ = check;
    }
}""")
            edges = self.guard.collect_route_edges(self.root)
            status, output = self.run_guard()
            self.assertEqual(edges, {key: 2}, output)
            self.assertEqual(status, 1, output)
            self.assertEqual(output.count(": b15-route-edge: "), 2, output)
            self.assert_b15_diagnostic(output, path, 3, "b15-route-edge", f"{key} (found 2, allowed 0)")

        with self.subTest(case="complex_headers"):
            # Start with no allowance so the guard reports the import's line too.
            self.write(path, "")
            self.write_b15_baseline()
            self.write(path, imported + """
fn complex_headers(cb: Option<fn()>, items: Vec<fn()>) {
    if let Some(check) = { check(); cb } && { check(); true } {
        check();
    }
    for check in { check(); items } {
        check();
    }
    if let Some(check) = match cb { Some(v) => Some(v), None => None } {
        check();
    }
    if let Some(check) = cb {
        check();
    }
    {
        check();
    }
}""")
            edges = self.guard.collect_route_edges(self.root)
            output = self.b15_failure()
            self.assertEqual(edges, {key: 4}, output)
            self.assertEqual(output.count(": b15-route-edge: "), 4, output)
            for line in (1, 3, 6, 16):
                self.assert_b15_diagnostic(
                    output, path, line, "b15-route-edge", f"{key} (found 4, allowed 0)"
                )

    def test_b15_route_edges_end_pattern_scopes_at_the_body(self) -> None:
        self.write_b15_workspace()
        path = f"{ROUTES}/sessions/mod.rs"
        key = "sessions / library / check"
        self.write(f"{ROUTES}/library/mod.rs", "pub fn check() {}")
        # Keep the body and the following statement on separate lines. A false
        # positive in the body can otherwise cancel a missed initializer call.
        for case, body, expected in (
            ("deref", """if let Some(check) = cb { check(); }
    *out = true;""", [1]),
            ("initializer", """if let Some(check) = cb { let _ = check; }
    *out = Data { value: check() };""", [1, 4]),
            ("both_calls", """if let Some(check) = cb { check(); }
    *out = Data { value: check() };""", [1, 4]),
            ("operators", """if let Some(check) = cb { check(); }
    &x; check();
    if let Some(check) = cb { check(); }
    -x; check();
    if let Some(check) = cb { check(); }
    <T as U>::f(); check();""", [1, 4, 6, 8]),
            ("operands", """if let Some(check) = { a } * b { check(); }
    if let Some(check) = { check(); cb } && { check(); true } { check(); }""", [1, 4]),
            ("nested", """if let Some(check) = match cb { x => x } { check(); }
    *out = true;
    if flag {} else if let Some(check) = cb { check(); }
    *out = Data { value: check() };""", [1, 6]),
            ("loops", """while let Some(check) = { iter.next() } { check(); }
    *out = true;
    for check in { check(); items } { check(); }
    *out = true;""", [1, 5]),
        ):
            with self.subTest(case=case):
                self.write(path, f"""use crate::routes::library::check;
fn f() {{
    {body}
}}""")
                sites = self.guard.route_occurrences(self.root)
                self.assertEqual([line for _, line in sites[key]], expected)

    def test_b15_route_edges_prefer_values_for_qualified_calls(self) -> None:
        self.write_b15_workspace()
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        self.write(f"{ROUTES}/library/mod.rs", "pub fn users<T>() {}")
        path = f"{ROUTES}/sessions/mod.rs"
        imports = """use crate::routes::users;
use crate::routes::library::users;"""
        function = "sessions / library / users"
        helper = "sessions / users / require_user_scope"
        for case, source, expected in (
            ("self", imports + "\nfn f() { self::users(); }", {function: 2}),
            ("mixed", imports + """
fn f() {
    let users = 1;
    self::users();
    self::users::<u8>();
    self::users::require_user_scope();
    crate::routes::sessions::users();
    let _ = self::users;
}""", {function: 4, helper: 1}),
            ("nested", """mod z {
    pub use crate::routes::users;
    pub use crate::routes::library::users;
}
fn f() { z::users(); }""", {"sessions / users / self": 1, function: 2}),
            ("non_call", imports + "\nfn f() { let _ = self::users; }", {function: 1}),
        ):
            with self.subTest(case=case):
                self.write(path, source)
                self.assertEqual(self.guard.collect_route_edges(self.root), expected)

    def test_b15_route_edges_resolve_reexports_in_either_order(self) -> None:
        self.write_b15_workspace()
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;\nmod other;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        self.write(f"{ROUTES}/library/mod.rs", "pub fn users() {}")
        self.write(f"{ROUTES}/other.rs", "pub fn users() {}")
        path = f"{ROUTES}/sessions/mod.rs"
        imported = "use self::z::users;"
        function = "sessions / library / users"
        for symbol in ("users", "*"):
            module = f"""mod z {{
    pub use crate::routes::users;
    pub use crate::routes::library::{symbol};
}}"""
            for case, source in (
                ("before", f"{imported}\n{module}"),
                ("after", f"{module}\n{imported}"),
                ("outer_glob", f"use crate::routes::other::*;\n{imported}\n{module}"),
                ("chain", f"""use self::a::users;
mod a {{ pub(in crate::routes::sessions) use super::z::users; }}
{module}"""),
            ):
                with self.subTest(symbol=symbol, case=case):
                    self.write(path, source + "\nfn f() { users(); users::require_user_scope(); }")
                    edges = self.guard.collect_route_edges(self.root)
                    self.assertEqual(edges.get(function, 0), 2 if symbol == "users" else 1)
                    self.assertEqual(edges["sessions / users / require_user_scope"], 1)
                    self.assertNotIn("sessions / other / users", edges)

        with self.subTest(case="downstream_glob"):
            self.write(path, """use self::z::users;
use crate::routes::other::*;
mod z {
    pub use crate::routes::users;
    pub use crate::routes::library::*;
}
mod child {
    use super::*;
    fn f() { users(); }
}""")
            edges = self.guard.collect_route_edges(self.root)
            self.assertEqual(edges.get(function, 0), 1)
            self.assertNotIn("sessions / other / users", edges)

        with self.subTest(case="block_import"):
            self.write(path, """fn f() {
    let users = 1;
    {
        use self::z::users;
        users();
    }
}
mod z {
    pub use crate::routes::users;
    pub use crate::routes::library::users;
}""")
            self.assertEqual(self.guard.collect_route_edges(self.root)[function], 2)

        for prefix in ("z", "self::z"):
            with self.subTest(prefix=prefix):
                self.write(path, f"""use {prefix}::users;
use self::exports as z;
use crate::routes::library::users;
mod exports {{ pub use crate::routes::users; }}
fn f() {{ users(); users::require_user_scope(); }}""")
                edges = self.guard.collect_route_edges(self.root)
                self.assertEqual(edges[function], 2)
                self.assertEqual(edges["sessions / users / require_user_scope"], 1)

        with self.subTest(case="private_override"):
            self.write(path, """mod z {
    pub use crate::routes::other::*;
    use self::y::users;
    mod y { pub use crate::routes::library::*; }
}
use self::z::*;
fn f() { users(); }""")
            # Only the private import in z can see the library function.
            sites = self.guard.route_occurrences(self.root)
            self.assertEqual([line for _, line in sites[function]], [3])
            self.assertNotIn("sessions / other / users", sites)

    def test_b15_route_edges_wait_for_foreign_reexport_namespaces(self) -> None:
        self.write_routes("mod library; mod sessions; mod users; mod other;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        self.write(f"{ROUTES}/other.rs", "pub fn users() {}")
        export = "pub use self::exports::users;"
        module = "mod exports { pub use crate::routes::users; }"
        library = "use crate::routes::library::users;"
        other = "use crate::routes::other::users;"
        for first, second in ((export, module), (module, export)):
            self.write(f"{ROUTES}/library.rs", f"{first}\n{second}")
            for a, b in ((library, other), (other, library)):
                with self.subTest(export_first=first == export, library_first=a == library):
                    self.write(f"{ROUTES}/sessions.rs", f"{a}\n{b}\n"
                               "fn f() { users(); users::require_user_scope(); }")
                    edges = self.guard.collect_route_edges(self.root)
                    self.assertEqual(edges["sessions / other / users"], 2)
                    self.assertEqual(edges["sessions / library / users"], 1)
                    self.assertEqual(edges["sessions / library / users::require_user_scope"], 1)

    def test_b15_route_edges_reexpand_globs_after_module_override(self) -> None:
        self.write_routes("mod library; mod sessions; mod other;")
        self.write(f"{ROUTES}/library/mod.rs", "pub fn users() {}")
        self.write(f"{ROUTES}/other.rs", "pub fn users() {}")
        modules = """mod exports { pub use crate::routes::other as z; }
mod aliases { pub use crate::routes::library as z; }"""
        for first, second in (("exports", "z"), ("z", "exports")):
            imports = f"use self::{first}::*;\nuse self::{second}::*;\nuse self::aliases::z;"
            for parts in ((imports, modules), (modules, imports)):
                with self.subTest(first_glob=first, imports_first=parts[0] == imports):
                    source = "\n".join((*parts, "fn f() { users(); }"))
                    self.write(f"{ROUTES}/sessions/mod.rs", source)
                    edges = self.guard.collect_route_edges(self.root)
                    calls = [key for key in edges if key.endswith(" / users")]
                    self.assertEqual(calls, ["sessions / library / users"])
                    self.assertEqual(edges["sessions / library / *"], 1)

    def test_b15_route_edges_skip_private_glob_overrides(self) -> None:
        self.write_routes("mod library; mod sessions; mod users; mod other;")
        for path in ("library/mod.rs", "users.rs", "other.rs"):
            self.write(f"{ROUTES}/{path}", "pub fn users() {}")
        module = """mod z {
    pub use crate::routes::other::*;
    use self::helpers::users;
    mod helpers { pub use crate::routes::library::users; }
}"""
        globs = ("self::z", "crate::routes::users")
        for first, second in (globs, globs[::-1]):
            imports = f"use {first}::*;\nuse {second}::*;"
            for parts in ((module, imports), (imports, module)):
                with self.subTest(first_glob=first, module_first=parts[0] == module):
                    source = "\n".join((*parts, "fn f() { users(); }"))
                    self.write(f"{ROUTES}/sessions/mod.rs", source)
                    edges = self.guard.collect_route_edges(self.root)
                    self.assertEqual(edges.get("sessions / users / users", 0), 1)
                    self.assertNotIn("sessions / other / users", edges)
                    self.assertEqual(edges["sessions / library / users"], 2)

    def test_b15_route_edges_prefer_known_values_to_foreign_fallbacks(self) -> None:
        self.write_routes("mod library; mod sessions; mod other; mod facade;")
        self.write(f"{ROUTES}/library.rs", "")
        self.write(f"{ROUTES}/facade.rs", "pub use crate::routes::library::missing;")
        self.write(f"{ROUTES}/other.rs", "pub fn missing() {}")
        chain = """mod a { pub use crate::routes::library::missing; }
mod b { pub use super::a::missing; }"""
        known = "use crate::routes::other::missing;"
        for prefix in ("crate::routes::library", "self::b", "crate::routes::facade"):
            unknown = f"use {prefix}::missing;"
            for imports in ((unknown, known), (known, unknown), (unknown,)):
                with self.subTest(prefix=prefix, imports=imports):
                    source = "\n".join((chain, *imports, "fn f() { missing(); }"))
                    self.write(f"{ROUTES}/sessions.rs", source)
                    sites = self.guard.route_occurrences(self.root)
                    line = len(imports) + 3
                    call = [key for key, refs in sites.items() if refs[-1][1] == line]
                    router = "facade" if prefix.endswith("facade") else "library"
                    if known in imports:
                        router = "other"
                    self.assertEqual(call, [f"sessions / {router} / missing"])

    def test_b15_route_edges_resolve_seeded_glob_cycles(self) -> None:
        self.write_routes("mod library; mod sessions;")
        self.write(f"{ROUTES}/library.rs", "pub fn users() {}")
        module = """mod a {
    pub use super::b::*;
    pub use crate::routes::library::*;
    pub use super::b::looped;
}"""
        for symbol in ("*", "users"):
            with self.subTest(symbol=symbol):
                self.write(f"{ROUTES}/sessions.rs", f"""{module}
mod b {{
    pub use super::a::{symbol};
    pub use super::a::looped;
}}
use self::b::*;
fn f() {{ users(); looped(); }}""")
                self.assertEqual(self.guard.collect_route_edges(self.root), {
                    "sessions / library / *": 1,
                    "sessions / library / users": 2 if symbol == "users" else 1,
                })

    def test_b15_route_occurrences_are_stable_across_file_orders(self) -> None:
        self.write_routes("mod library; mod sessions;")
        self.write(f"{ROUTES}/library.rs", "pub fn users() {}")
        self.write(f"{ROUTES}/sessions/mod.rs", "mod detail; use crate::routes::library::users;")
        self.write(f"{ROUTES}/sessions/detail.rs", "use super::*; fn f() { users(); }")
        files = self.guard.production_sources(self.root / API / "src")
        forward = self.guard.route_occurrences(self.root, files)
        backward = self.guard.route_occurrences(self.root, dict(reversed(files.items())))
        key = "sessions / library / users"
        self.assertEqual([path.name for path, _ in forward[key]], ["detail.rs", "mod.rs"])
        self.assertEqual(backward, forward)

    def test_b15_route_edges_separate_value_globs_from_module_paths(self) -> None:
        self.write_b15_workspace()
        self.append_fixture(f"{ROUTES}/mod.rs", "mod users;")
        self.write(f"{ROUTES}/users.rs", "pub fn require_user_scope() {}")
        (self.root / ROUTES / "library/mod.rs").unlink()
        self.write(f"{ROUTES}/library.rs", "pub fn users() {}")
        self.write_b15_baseline()
        path = f"{ROUTES}/sessions/mod.rs"
        glob = "sessions / library / *"
        qualified = "sessions / users / require_user_scope"
        bare = "sessions / library / users"
        for symbol, expected in (
            ("*", {glob: 1, qualified: 1, bare: 1}),
            ("users", {bare: 2, qualified: 1}),
        ):
            with self.subTest(symbol=symbol):
                self.write(path, f"""use crate::routes::users;
fn f() {{
    use crate::routes::library::{symbol};
    users::require_user_scope();
    users();
}}""")
                edges = self.guard.collect_route_edges(self.root)
                output = self.b15_failure()
                self.assertEqual(edges, expected, output)
                self.assertEqual(output.count(": b15-route-edge: "), 3, output)
                imported = f"sessions / library / {symbol}"
                for line, key in ((3, imported), (4, qualified), (5, bare)):
                    detail = f"{key} (found {expected[key]}, allowed 0)"
                    self.assert_b15_diagnostic(output, path, line, "b15-route-edge", detail)

    def test_b15_mutual_router_references_cannot_be_baselined(self) -> None:
        self.write_b15_workspace(baseline=True)
        self.write(f"{ROUTES}/items/mod.rs", "fn item() { super::images::image(); }")
        baseline = self.root / B15_BASELINE
        initial = baseline.read_bytes()
        self.write(f"{ROUTES}/images/mod.rs", "fn image() { super::items::item(); }")
        for write in (False, True):
            with self.subTest(write=write):
                problems = self.guard.b15_violations(self.root, write_baseline=write)
                self.assertEqual([detail for _, _, rule, detail in problems
                                  if rule == "b15-mutual-routers"], ["images <-> items"])
                self.assertEqual(baseline.read_bytes(), initial)

    def test_b15_route_edges_ignore_same_router_helpers(self) -> None:
        self.write_b15_workspace()
        self.assertEqual(self.guard.collect_route_edges(self.root), {})
        self.write_b15_baseline()
        self.write(f"{ROUTES}/items/mod.rs", """mod helper;
mod dto;
mod detail;
fn shared() {}""")
        self.write(f"{ROUTES}/items/helper.rs", "pub(super) fn foo() {}")
        self.write(f"{ROUTES}/items/dto.rs", "pub(super) fn bar() {}")
        self.write(f"{ROUTES}/items/detail.rs", """use super::helper::foo;
use crate::routes::items::dto::bar;
use super::super::items::shared;
pub(in crate::routes::items) fn baz() {
    super::helper::foo();
    crate::routes::items::dto::bar();
    foo();
    bar();
    shared();
}""")
        self.assertEqual(self.guard.collect_route_edges(self.root), {})
        self.assert_clean()

    def test_w5_rejects_unidirectional_routes_even_during_rebaseline(self):
        self.write_b15_workspace(baseline=True)
        path = f"{ROUTES}/items/mod.rs"
        baseline = self.root / B15_BASELINE
        saved = baseline.read_bytes()
        for symbol in ("load", "save"):
            self.write(path, f"fn show() {{ crate::routes::images::{symbol}(); }}")
            for write in (False, True):
                issues = list(self.guard.b15_violations(self.root, write_baseline=write))
                self.assertTrue(any(rule == "b15-route-edge" and symbol in message for _, _, rule, message in issues))
                self.assertEqual(baseline.read_bytes(), saved)
            self.write(path, "")
            self.assert_clean()

    def test_w5_service_factory_cannot_be_passed_to_workers(self):
        self.write_b15_workspace(baseline=True)
        path = f"{APP}/src/worker.rs"
        self.write(path, "use crate::runtime::{ServiceFactory, JobRuntime}; impl crate::runtime::ServiceFactory {}")
        self.assert_clean()
        for source in (
            "fn run(state: &crate::runtime::ServiceFactory) {}",
            "struct Worker { state: Arc<ServiceFactory> }",
            "type Worker = (Task, ServiceFactory);",
            "use crate::runtime::ServiceFactory as Deps; struct Worker(Deps);",
        ):
            with self.subTest(source=source):
                self.write(path, source)
                self.assertIn("b15-composition", self.b15_failure())

    def test_w5_forbids_engine_dependencies_and_composition_types_in_handlers(self):
        self.write_b15_workspace(baseline=True)
        path = f"{ROUTES}/items/mod.rs"
        for name in ("ServiceFactory", "HttpServices", "ServiceWiring", "emby_media", "emby_db", "emby_metadata"):
            with self.subTest(name=name):
                self.write(path, f"use host::{name} as Service;")
                self.assertIn("b15-composition", self.b15_failure())
        self.write(path, "")
        manifest = f"{API}/Cargo.toml"
        self.append_fixture(manifest, '[dev-dependencies]\nfixture = {package="emby-media", path="../emby-media"}')
        self.assertIn("b15-dependency", self.b15_failure())
        self.append_fixture(manifest, '[build-dependencies]\nengine = {package="emby-media", path="../emby-media"}')
        self.assertIn("b15-dependency", self.b15_failure())

    def test_b15_ignores_comments_strings_and_test_only_modules(self) -> None:
        self.write_b15_workspace(baseline=True)
        path = f"{ROUTES}/items/mod.rs"
        self.write(path, r'''struct LocalService;
fn live(state: &LocalService) {
    // state.db; use crate::routes::images::line;
    /* outer /* nested */ state.db; use crate::routes::images::block; */
    let _ = "state.db; use crate::routes::images::quoted;";
    let _ = r##"state.db; use crate::routes::images::raw;"##;
}
#[cfg(test)] mod tests {
    use super::AppState;
    use crate::routes::images::inline;
    fn read(state: &AppState) { let _ = state.db; }
}
#[test] fn sync_test() {
    use crate::routes::images::sync;
    let state: &AppState = todo!();
    let _ = state.db;
}
#[tokio::test] async fn async_test() {
    use crate::routes::images::asynchronous;
    let state: &AppState = todo!();
    let _ = state.db;
}
#[cfg(test)] mod test_helpers;''')
        self.write(f"{ROUTES}/items/test_helpers.rs", """use emby_app::runtime::AppState;
use crate::routes::images::external;
fn read(state: &AppState) { let _ = state.db; }""")
        self.assertEqual(self.guard.collect_state_uses(self.root), {})
        self.assertEqual(self.guard.collect_route_edges(self.root), {})
        self.assert_clean()

        # The same external file is in scope when its declaration loses the gate.
        self.write_legacy_state()
        self.write(path, "mod test_helpers;")
        self.assertEqual(self.guard.collect_state_uses(self.root), {
            "emby-api / routes::items::test_helpers / read / AppState / db": 1,
        })
        self.assertEqual(self.guard.collect_route_edges(self.root), {"items / images / external": 1})

    def test_b15_pg19_ledger_rejects_disappeared_test(self) -> None:
        ledger = self.write_pg19_workspace()
        self.assert_clean()
        expected = {f"tests::{name}" for name in W0_SERVER_ORIGINS}
        expected.update(f"scanner_service::tests::{name}" for name in W0_SCANNER_ORIGINS)
        self.assertEqual(len(expected), 28)
        expected -= {f"tests::{name}" for name in W1_MIGRATION_ORIGINS}
        self.assertEqual(len(expected), 24)
        self.assert_ignored_pg_tests("linlang-server", expected)
        self.assert_ignored_pg_tests("emby-app", W1_APP_TESTS)
        self.assertEqual(list(self.guard.pg19_ledger_violations(self.root)), [])

        # Choose an origin outside W1 so its removal cannot trip the W1 list check.
        name = "watcher_incremental_sidecar_refresh_updates_changed_slots_and_nfo_only"
        source = (self.root / SERVER_TESTS).read_text(encoding="utf-8")
        original = pg19_test(name)
        for case, replacement in (
            ("deleted", ""),
            ("no longer ignored", original.replace("#[ignore]\n", "")),
            ("renamed", original.replace(name, "renamed_test")),
        ):
            with self.subTest(case=case):
                self.write(SERVER_TESTS, source.replace(original, replacement))
                self.assert_pg19_violation()

        self.write(SERVER_TESTS, source.replace(original, ""))
        ledger["tests"] = [test for test in ledger["tests"] if test["origin_test"] != name]
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

        # Lowering the declared count must not erase a historical origin either.
        ledger["origin_counts"][SERVER_TESTS] -= 1
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

    def test_b15_pg19_ledger_rejects_duplicate_destination(self) -> None:
        ledger = self.write_pg19_workspace()
        self.assert_clean()
        first, second = ledger["tests"][:2]
        # Keep every original destination covered in both cases.
        destinations = first["destinations"]
        destinations.append(second["destinations"][0])
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

        destinations[1] = destinations[0]
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

    def test_b15_pg19_ledger_requires_matching_ci_group(self) -> None:
        ledger = self.write_pg19_workspace()
        entry = next(t for t in ledger["tests"] if t["origin_test"] == STARTUP_ORIGIN)
        self.assert_clean()
        destination = entry["destinations"][0]
        destination["ci_group"] = "unknown"
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

        destination["ci_group"] = "server"
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

        destination["ci_group"] = "app"
        self.write_pg19_config(ledger)
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        for case, changed in (
            ("no filter", workflow.replace(" tasks::pg19::", "")),
            ("wrong filter", workflow.replace("tasks::pg19::", "tasks::other::")),
            ("missing step", workflow.rsplit("      - name:", 1)[0]),
            ("template database", workflow.replace("/linlang_ci_app_test", "/linlang_ci_test")),
        ):
            with self.subTest(case=case):
                self.write(CI_WORKFLOW, changed)
                self.assert_pg19_violation()

        # Even matching CI and ledger filters must select the destination.
        ledger["ci_groups"]["app"]["filter"] = "tasks::other::"
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

    def test_b15_pg19_ledger_validates_cargo_package_versions(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        selector = "--package linlang-server"
        self.assertEqual(workflow.count(selector), 1)
        manifest = "crates/emby-server/Cargo.toml"
        server = (self.root / manifest).read_text(encoding="utf-8")
        self.assertIn('version = "0.1.0"', server)

        def check_selectors(version_source: str) -> None:
            for spec, valid in (
                ("linlang-server@0.1.0", True),
                ("linlang-server@0.1", True),
                ("linlang-server@0", True),
                ("linlang-server@99.0.0", False),
                ("linlang-server@0.2", False),
                ("linlang-server@0.1.1", False),
                ("linlang-server@bad", False),
                ("linlang-server@", False),
                ("'linlang-*@0.1.0'", False),
            ):
                with self.subTest(version_source=version_source, spec=spec):
                    self.write(CI_WORKFLOW, workflow.replace(selector, f"--package {spec}"))
                    if valid:
                        self.assert_clean()
                    else:
                        self.assert_pg19_violation()

        check_selectors("explicit")
        self.append_fixture("Cargo.toml", '[workspace.package]\nversion = "0.1.0"')
        self.write(manifest, server.replace('version = "0.1.0"', "version.workspace = true"))
        check_selectors("inherited")

    def test_b15_pg19_ledger_excludes_backup_and_live_services(self) -> None:
        ledger = self.write_pg19_workspace()
        self.write_excluded_ignored_tests()
        self.assert_clean()
        excluded = [
            ("emby-app", "backup::tests::postgres_dump_restore_and_automatic_rollback"),
            ("emby-app", "runtime::cache::tests::shared_cache_isolates_restarts_and_old_session_keys"),
            ("emby-clouddrive", "client::tests::live_clouddrive2_readonly_system_info_and_auth_probe"),
        ]
        for package, _ in excluded:
            self.assert_ignored_pg_tests(package, W1_APP_TESTS if package == "emby-app" else set())

        destinations = ledger["tests"][0]["destinations"]
        for package, test in excluded:
            with self.subTest(package=package):
                group = f"excluded-{package}"
                ledger["ci_groups"][group] = {
                    "package": package, "database": f"linlang_ci_{group}_test",
                    "filter": test, "environment": "TEST_DATABASE_URL",
                }
                destinations.append({"package": package, "test": test, "ci_group": group})
                self.write_pg19_config(ledger)
                self.assert_pg19_violation()
            destinations.pop()
            del ledger["ci_groups"][group]

        self.write_pg19_config(ledger)
        self.assert_ignored_pg_tests("emby-app", W1_APP_TESTS)
        self.assert_clean()

        # Dropping both filters would also run the destructive backup test.
        ledger["ci_groups"]["app"]["filter"] = None
        self.write_pg19_config(ledger)
        self.assert_pg19_violation()

    def test_b15_pg19_ledger_supports_split_test(self) -> None:
        ledger = self.write_pg19_workspace()
        first = "startup_recovers_interrupted_tasks"
        second = "scheduler_claims_only_reserved_slots"
        entry = next(t for t in ledger["tests"] if t["origin_test"] == STARTUP_ORIGIN)
        self.set_app_destinations(entry, first, second)
        self.write_w1_pg19_destinations(ledger)
        self.assert_clean()
        source = (self.root / APP_PG19_TESTS).read_text(encoding="utf-8")
        self.write(APP_PG19_TESTS, source.replace(pg19_test(second), ""))
        self.assert_pg19_violation()

    def test_b15_pg19_ledger_rejects_deleted_additional_test(self) -> None:
        self.write_additional_pg19_test()
        self.write(APP_PG19_TESTS, "\n\n".join(pg19_test(name) for name in W1_APP_NAMES))
        self.assert_pg19_errors(
            "additional_tests[0]: missing ignored PG19 test emby-app tasks::pg19::late_registration"
        )

    def test_b15_pg19_ledger_rejects_unregistered_app_test(self) -> None:
        self.write_additional_pg19_test()
        self.append_fixture(APP_PG19_TESTS, pg19_test("unlisted"))
        self.assert_pg19_errors("unregistered ignored emby-app PG19 test tasks::pg19::unlisted")

    def test_b15_pg19_ledger_rejects_additional_test_duplicating_a_migration(self) -> None:
        ledger = self.write_additional_pg19_test()
        test = f"tasks::pg19::{STARTUP_ORIGIN}"
        ledger["additional_tests"].append(dict(ledger["additional_tests"][0], test=test))
        self.write_pg19_config(ledger)
        self.assert_pg19_errors(f"duplicate destination emby-app {test}")

    def test_b15_pg19_ledger_validates_additional_test_schema_and_ci_filter(self) -> None:
        ledger = self.write_additional_pg19_test()
        entry = ledger["additional_tests"][0]
        for invalid in (None, {}, [None], [dict(entry, kind="unit")],
                        [dict(entry, environment="DATABASE_URL")], [dict(entry, ci_group="")]):
            with self.subTest(invalid=invalid):
                ledger["additional_tests"] = invalid
                self.write_pg19_config(ledger)
                self.assert_pg19_violation()

        ledger["additional_tests"] = [entry]
        ledger["ci_groups"]["app"]["filter"] = STARTUP_ORIGIN
        self.write_pg19_config(ledger)
        self.assert_pg19_errors(
            "app: emby-app requires filter 'tasks::pg19::'",
            "emby-app: ignored CI tests must be scoped to 'tasks::pg19::'",
            *(msg for test in W1_APP_TESTS if STARTUP_ORIGIN not in test for msg in (
                f"app: filter {STARTUP_ORIGIN!r} misses {test}",
                f"app: CI filters do not run {test}",
            )),
            f"app: filter {STARTUP_ORIGIN!r} misses tasks::pg19::late_registration",
            "app: CI filters do not run tasks::pg19::late_registration",
        )

    def test_b15_pg19_ledger_rejects_disconnected_modules(self) -> None:
        ledger = self.write_pg19_workspace()
        self.assert_clean()
        main = "crates/emby-server/src/main.rs"
        source = (self.root / main).read_text(encoding="utf-8")
        self.write(main, source.replace("#[cfg(test)]\nmod tests;", ""))
        self.assertTrue((self.root / SERVER_TESTS).is_file())
        with self.subTest(module="tests", check="inventory"):
            self.assert_ignored_pg_tests("linlang-server", {
                f"scanner_service::tests::{name}" for name in W0_SCANNER_ORIGINS
            })
        with self.subTest(module="tests", check="ledger"):
            self.assert_pg19_violation()

        self.write(main, source)
        migrated = W1_APP_TESTS
        self.assert_ignored_pg_tests("emby-app", migrated)
        self.assert_clean()
        tasks = f"{APP}/src/tasks/mod.rs"
        self.write(tasks, "")
        self.assertTrue((self.root / APP_PG19_TESTS).is_file())
        with self.subTest(module="tasks::pg19", check="inventory"):
            self.assert_ignored_pg_tests("emby-app", set())
        with self.subTest(module="tasks::pg19", check="ledger"):
            self.assert_pg19_violation()

        # The declaration determines the module name even when the file has another name.
        (self.root / APP_PG19_TESTS).rename(self.root / APP / "src/tasks/startup.rs")
        self.write(tasks, '#[cfg(test)]\n#[path = "startup.rs"]\nmod pg19;')
        with self.subTest(target="lib.rs with #[path]"):
            self.assert_ignored_pg_tests("emby-app", migrated)
            self.assert_clean()

        # Match the workspace's explicit integration test target outside src/.
        self.append_fixture("tests/Cargo.toml", '[[test]]\nname = "integration"\npath = "integration.rs"')
        self.write("tests/integration.rs", pg19_test("integration_smoke"))
        with self.subTest(target="[[test]]"):
            self.assert_clean()
            self.assert_ignored_pg_tests("emby-integration-tests", {"integration_smoke"})

    def test_b15_pg19_ledger_respects_test_build_cfg(self) -> None:
        ledger = self.write_pg19_workspace()
        self.assert_clean()
        main = "crates/emby-server/src/main.rs"
        source = (self.root / main).read_text(encoding="utf-8")
        tests = (self.root / SERVER_TESTS).read_text(encoding="utf-8")
        scanner = {f"scanner_service::tests::{name}" for name in W0_SCANNER_ORIGINS}
        server = scanner | {f"tests::{name}" for name in W1_SERVER_ORIGINS}

        def assert_server_tests(expected: set[str]) -> None:
            self.assert_ignored_pg_tests("linlang-server", expected)
            if expected == server:
                self.assert_clean()
            else:
                self.assert_pg19_violation(count=len(server - expected))

        for cfg in (
            "all(test, unix)", 'all(test, target_os = "linux")',
            "any(test, debug_assertions)", "not(windows)",
            'all(test, target_endian = "little")', 'all(test, target_arch = "x86_64")',
            'all(test, not(feature = "disabled"))', "any(test, custom_unknown_cfg)",
            'not(target_feature = "neon")', 'target_feature = "sse2"',
            'target_feature = "fxsr"', 'target_feature = "sse"',
            'not(target_feature = "x87")', 'not(target_feature = "avx2")',
            'not(target_feature = "crt-static")', 'target_has_atomic = "64"',
            'not(target_has_atomic = "128")', 'target_has_atomic_primitive_alignment = "64"',
            'not(target_has_atomic_primitive_alignment = "128")', 'panic = "unwind"',
        ):
            with self.subTest(cfg=cfg):
                self.write(main, source.replace("#[cfg(test)]", f"#[cfg({cfg})]"))
                assert_server_tests(server)

        for cfg in (
            "any()", "false", "all(test, any())", "windows", 'feature = "disabled"',
            'all(test, not(target_endian = "little"))', "all(test, not(custom_unknown_cfg))",
            'all(test, not(target_os = "linux"))', 'all(test, not(unknown_key = "val"))',
            'target_feature = "avx2"', 'target_feature = "x87"',
            'target_has_atomic = "128"', 'panic = "abort"',
        ):
            with self.subTest(cfg=cfg):
                self.write(main, source.replace("#[cfg(test)]", f"#[cfg({cfg})]"))
                assert_server_tests(scanner)

        for cfg_attr, expected in (
            ('not(target_feature = "neon"), cfg(any())', scanner),
            ('target_feature = "neon", cfg(any())', server),
            ('target_feature = "sse2", cfg(any())', scanner),
            ("proc_macro, cfg(any())", server),
            ("custom_unknown_cfg, cfg(any())", scanner),
            ("custom_unknown_cfg, cfg(test)", server),
            ("custom_unknown_cfg, cfg(all())", server),
            ("custom_unknown_cfg, cfg(not(test))", scanner),
            ("custom_unknown_cfg, cfg(other_unknown)", scanner),
            ("custom_unknown_cfg, allow(dead_code)", server),
            ('custom_unknown_cfg, path = "other.rs"', scanner),
            ("custom_unknown_cfg, cfg_attr(true, cfg(any()))", scanner),
            ("custom_unknown_cfg, cfg_attr(false, cfg(any()))", server),
            ('custom_unknown_cfg, cfg_attr(false, path = "other.rs")', server),
            ("test, cfg_attr(custom_unknown_cfg, cfg(any()))", scanner),
            ('custom_unknown_cfg, cfg_attr(other_unknown, path = "other.rs")', scanner),
            ('custom_unknown_cfg, cfg_attr(target_feature = "sse2", cfg(any()))', scanner),
            ('custom_unknown_cfg, cfg_attr(target_feature = "neon", cfg(any()))', server),
            ("custom_unknown_cfg, allow(dead_code), cfg(any())", scanner),
        ):
            with self.subTest(cfg_attr=cfg_attr):
                self.write(main, source.replace("#[cfg(test)]", f"#[cfg_attr({cfg_attr})]"))
                assert_server_tests(expected)

        self.write(main, source)
        for inner, expected in (
            ("#![cfg(any())]", scanner),
            ("#![cfg_attr(custom_unknown_cfg, cfg(any()))]", scanner),
            ("#![cfg_attr(custom_unknown_cfg, cfg(test))]", server),
        ):
            with self.subTest(inner=inner):
                self.write(SERVER_TESTS, inner + "\n" + tests)
                assert_server_tests(expected)

        startup = pg19_test(RETAINED_ORIGIN)
        missing = f"{RETAINED_ORIGIN}: missing ignored PG19 test linlang-server tests::{RETAINED_ORIGIN}"
        for predicate, errors in (("custom_unknown_cfg", [missing]), ("proc_macro", [])):
            with self.subTest(required=predicate):
                gated = f"#[cfg_attr({predicate}, cfg(any()))]\n{startup}"
                self.write(SERVER_TESTS, tests.replace(startup, gated))
                self.assert_pg19_errors(*errors)

        for gated in (
            "#[cfg(any())]\n" + startup,
            startup.replace(
                '#[tokio::test(flavor = "current_thread")]', "#[cfg_attr(custom_unknown_cfg, test)]"
            ),
            startup.replace("#[ignore]", "#[cfg_attr(custom_unknown_cfg, ignore)]"),
        ):
            with self.subTest(function=gated):
                self.write(SERVER_TESTS, tests.replace(startup, gated))
                assert_server_tests(server - {f"tests::{RETAINED_ORIGIN}"})

        self.write(SERVER_TESTS, tests)
        self.assert_clean()
        self.write(f"{APP}/src/tasks/mod.rs", "#[cfg(any())]\nmod pg19;")
        self.assert_ignored_pg_tests("emby-app", set())
        self.assert_pg19_violation()

    def test_b15_pg19_ledger_audits_possibly_reachable_tests(self) -> None:
        self.write_pg19_workspace()
        member = self.root / "crates/emby-server"
        self.append_fixture("crates/emby-server/src/main.rs", "mod extra;")
        registered, _ = self.guard.ignored_test_inventory(member)
        errors = (
            "unregistered ignored server PG19 test extra::unlisted",
            "linlang-server: CI must filter out ignored backup/live-service tests",
        )
        normal = "#[test] #[ignore]"
        for guard, reach in (
            (f"#[cfg_attr(proc_macro, cfg(any()))] {normal}", "definite"),
            (f"#[cfg_attr(custom_unknown_cfg, cfg(any()))] {normal}", "possible"),
            (f"#[cfg(custom_unknown_cfg)] {normal}", "possible"),
            ("#[cfg_attr(custom_unknown_cfg, test)] #[ignore]", "possible"),
            ("#[test] #[cfg_attr(custom_unknown_cfg, ignore)]", "possible"),
            ("#![cfg_attr(custom_unknown_cfg, cfg(any()))]", "possible"),
            (f"#[cfg(any())] {normal}", "disabled"),
            (f"#[cfg(windows)] {normal}", "disabled"),
        ):
            with self.subTest(guard=guard):
                inner, attrs = (guard, normal) if guard.startswith("#!") else ("", guard)
                self.write("crates/emby-server/src/extra.rs", f"""{inner}
{attrs}
fn unlisted() {{ let _ = std::env::var("TEST_DATABASE_URL"); }}
{attrs}
fn backup() {{ let _ = std::env::var("LINLANG_BACKUP_TEST_DATABASE_URL"); }}""")
                self.assert_pg19_errors(*(errors if reach != "disabled" else ()))
                expected = (registered | {"extra::unlisted"}, {"extra::backup"})
                self.assertEqual(self.guard.ignored_test_inventory(member),
                                 expected if reach == "definite" else (registered, set()))

    def test_b15_pg19_ledger_audits_conditional_module_paths(self) -> None:
        self.write_pg19_workspace()
        self.append_fixture("crates/emby-server/src/main.rs", """
#[cfg_attr(custom_unknown_cfg, path = "alt_tests.rs")]
mod extra;
#[cfg_attr(custom_unknown_cfg, path = "redirect")]
mod inline { mod nested; }""")
        cases = (
            ("extra.rs", "extra", "default_file"),
            ("alt_tests.rs", "extra", "alternate_file"),
            ("inline/nested.rs", "inline::nested", "default_base"),
            ("redirect/nested.rs", "inline::nested", "alternate_base"),
        )
        for file, _, name in cases:
            self.write(f"crates/emby-server/src/{file}", f"""
#[test] #[ignore] fn {name}() {{}}
#[test] #[ignore = "pg_dump"] fn backup_{name}() {{}}""")
        self.assert_pg19_errors(
            *(f"unregistered ignored server PG19 test {module}::{name}" for _, module, name in cases),
            "linlang-server: CI must filter out ignored backup/live-service tests",
        )
        member = self.root / "crates/emby-server"
        registered, excluded = self.guard.ignored_test_inventory(member)
        self.assertEqual((len(registered), excluded), (24, set()))
        self.assert_ignored_pg_tests("emby-app", W1_APP_TESTS)
        self.assertEqual(self.guard.ignored_test_inventory(member, possible=True), (
            registered | {f"{module}::{name}" for _, module, name in cases},
            {f"{module}::backup_{name}" for _, module, name in cases},
        ))

    def test_b15_pg19_ledger_checks_possible_exclusions(self) -> None:
        ledger = self.write_pg19_workspace()
        test = f"tests::{RETAINED_ORIGIN}"
        ledger["excluded_tests"] = [{
            "package": "linlang-server", "test": test, "environment": "LINLANG_BACKUP_TEST_DATABASE_URL",
        }]
        self.write_pg19_config(ledger)
        source = (self.root / SERVER_TESTS).read_text(encoding="utf-8")
        startup = pg19_test(RETAINED_ORIGIN)
        for predicate in ("custom_unknown_cfg", "windows"):
            with self.subTest(predicate=predicate):
                extra = f'#[cfg_attr({predicate}, ignore = "pg_restore")]'
                changed = startup.replace("#[ignore]", f"#[ignore]\n{extra}")
                self.write(SERVER_TESTS, source.replace(startup, changed))
                if predicate == "windows":
                    self.assert_pg19_errors(f"invalid or duplicate excluded test linlang-server {test}")
                else:
                    self.assert_pg19_errors(
                        f"linlang-server {test}: backup/live-service tests must not be registered as PG19",
                        "linlang-server: CI must filter out ignored backup/live-service tests",
                    )

    def test_pg19_ci_selects_registered_cargo_targets(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        self.assert_pg19_errors()
        for package, valid, invalid, count in (
            ("linlang-server", ("--bin linlang-server", "--bin=linlang-server", "--bins",
                                "--tests", "--benches", "--all-targets", "--lib --bins"),
             ("--lib", "--bin wrong", "--bin=wrong", "--test linlang-server",
              "--doc", "--examples", "--example linlang-server", "--bench=linlang-server"), 24),
            ("emby-app", ("--lib", "--tests", "--benches", "--all-targets"),
             ("--bins", "--bin emby-app"), 5),
        ):
            command = f"cargo test --package {package}"
            self.assertEqual(workflow.count(command), 1)
            for flags in (*valid, *invalid):
                with self.subTest(package=package, flags=flags):
                    self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                    if flags in valid:
                        self.assert_pg19_errors()
                    else:
                        errors = list(self.guard.pg19_ledger_violations(self.root))
                        self.assertEqual(len(errors), count, errors)
                        self.assertTrue(all("CI filters do not run" in msg for *_, msg in errors))

    def test_pg19_ci_plural_selectors_catch_excluded_library_tests(self) -> None:
        self.write_pg19_workspace()
        self.write_excluded_ignored_tests()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        workflow = workflow.replace("for db in ", "for db in linlang_ci_extra_test ")
        self.assert_pg19_errors()
        for package in ("emby-clouddrive", "emby-app"):
            errors = [f"{package}: CI must filter out ignored backup/live-service tests"]
            if package == "emby-app":
                errors.append("emby-app: ignored CI tests must be scoped to 'tasks::pg19::'")
            for flag in ("--tests", "--benches"):
                with self.subTest(package=package, flag=flag):
                    self.write(CI_WORKFLOW, workflow + f"""
      - name: Additional ignored tests
        env:
          TEST_DATABASE_URL: postgres://linlang:password@127.0.0.1:5432/linlang_ci_extra_test
        run: cargo test -p {package} {flag} -- --ignored""")
                    self.assert_pg19_errors(*errors)

    def test_pg19_cargo_selectors_respect_target_defaults_and_overrides(self) -> None:
        self.write_pg19_workspace()
        self.append_fixture(f"{APP}/Cargo.toml", """[[bin]]
name = "disabled"
test = false
bench = false
[[test]]
name = "bench_only"
test = false
bench = true
[[example]]
name = "both"
test = true
bench = true
[[bench]]
name = "test_only"
test = true
bench = false""")
        for path in ("src/bin/tool", "src/bin/disabled", "tests/integration", "tests/bench_only",
                     "examples/demo", "examples/both", "benches/speed", "benches/test_only"):
            self.write(f"{APP}/{path}.rs", "fn main() {}")
        targets = self.guard.cargo_test_targets(self.root / APP)
        tests = {"emby_app", "tool", "integration", "both", "test_only"}
        benches = {"emby_app", "tool", "bench_only", "both", "speed"}
        for flags, expected in (
            ("", tests), ("--tests", tests), ("--benches", benches),
            ("--all-targets", tests | benches | {"disabled", "demo"}),
            ("--tests --benches", tests | benches),
            ("--tests --bin disabled", tests | {"disabled"}),
            ("--lib", {"emby_app"}), ("--bins", {"tool", "disabled"}),
            ("--test bench_only", {"bench_only"}), ("--bench test_only", {"test_only"}),
            ("--examples", {"demo", "both"}), ("--example=demo", {"demo"}), ("--doc", set()),
        ):
            with self.subTest(flags=flags):
                args = ["-p", "emby-app", *flags.split(), "--", "--ignored"]
                command, = self.guard.cargo_ignored_tests(args, {}, {"emby-app": "0.1.0"})
                self.assertEqual({t.name for t in targets if command.selects_target({t})}, expected)

    def test_pg19_ci_disabled_library_requires_explicit_selection(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        command = "cargo test --package emby-app"
        self.append_fixture(f"{APP}/Cargo.toml", "[lib]\ntest = false")
        self.assert_ignored_pg_tests("emby-app", set())
        for flags in ("", "--tests", "--lib", "--benches", "--all-targets"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                if flags in ("", "--tests"):
                    errors = list(self.guard.pg19_ledger_violations(self.root))
                    self.assertEqual(len(errors), len(W1_APP_TESTS))
                    for test in W1_APP_TESTS:
                        self.assertTrue(any(test in msg for *_, msg in errors), test)
                else:
                    self.assert_pg19_errors()

    def test_pg19_ci_explicit_targets_still_check_disabled_exclusions(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        command = "cargo test --package linlang-server"
        manifest = (self.root / SERVER / "Cargo.toml").read_text(encoding="utf-8")
        disabled = manifest.replace("[lib]", "[lib]\ntest = false\nbench = false") + """
[[bin]]
name = "offline"
test = false
bench = false"""
        self.write(f"{SERVER}/Cargo.toml", disabled)
        self.append_fixture(f"{SERVER}/src/lib.rs", '#[test] #[ignore = "pg_dump"] fn backup() {}')
        self.write(f"{SERVER}/src/bin/offline.rs", 'fn main() {}\n#[test] #[ignore = "live local"] fn live() {}')
        self.write(f"{SERVER}/examples/demo.rs", "fn main() {}\n" + pg19_test("non_default"))
        for possible in (False, True):
            with self.subTest(possible=possible):
                pg, excluded = self.guard.ignored_test_inventory(self.root / SERVER, possible=possible)
                self.assertEqual(len(pg), 24)
                self.assertEqual(excluded, set())
        for flags in ("", "--tests", "--benches", "--bin linlang-server"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                self.assert_pg19_errors()
        for flags in ("--tests --lib", "--bin linlang-server --bin offline", "--bins", "--all-targets"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                errors = ["linlang-server: CI must filter out ignored backup/live-service tests"]
                if flags == "--all-targets":
                    errors.append("unregistered ignored server PG19 test non_default")
                self.assert_pg19_errors(*errors)
        self.write(f"{SERVER}/Cargo.toml", disabled.replace("bench = false", "bench = true", 1))
        self.write(CI_WORKFLOW, workflow.replace(command, f"{command} --benches"))
        self.assert_pg19_errors("linlang-server: CI must filter out ignored backup/live-service tests")

    def test_pg19_ci_requires_each_destination_in_a_selected_target(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        command = "cargo test --package linlang-server"
        source = (self.root / SERVER_TESTS).read_text(encoding="utf-8")
        moved = pg19_test(RETAINED_ORIGIN)
        self.assertEqual(source.count(moved), 1)
        self.write(SERVER_TESTS, source.replace(moved, ""))
        self.append_fixture(f"{SERVER}/Cargo.toml", '[[test]]\nname = "retained"\npath = "checks.rs"')
        self.write(f"{SERVER}/checks.rs", f"mod tests {{\n{moved}\n}}")
        self.assert_pg19_errors()
        for flags in ("--bins --test retained", "--bin linlang-server --test=retained", "--bins --tests"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                self.assert_pg19_errors()
        for flags in ("--bins", "--bins --test wrong", "--bins --example retained"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                self.assert_pg19_errors(f"server: CI filters do not run tests::{RETAINED_ORIGIN}")

    def test_pg19_ci_checks_exclusions_only_in_selected_targets(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        command = "cargo test --package linlang-server"
        # The library's excluded test has the same libtest name as a retained binary test.
        self.append_fixture(f"{SERVER}/src/lib.rs", f"""mod tests {{
    #[test] #[ignore = "pg_dump"] fn {RETAINED_ORIGIN}() {{}}
}}""")
        self.write(f"{SERVER}/tests/live.rs", '#[test] #[ignore = "live local"] fn live() {{}}')
        for flags in ("--bin linlang-server", "--bins", "--bins --test other"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                self.assert_pg19_errors()
        for flags in ("", "--all-targets", "--bins --lib", "--bins --test live", "--bins --tests"):
            with self.subTest(flags=flags):
                self.write(CI_WORKFLOW, workflow.replace(command, f"{command} {flags}"))
                self.assert_pg19_errors("linlang-server: CI must filter out ignored backup/live-service tests")

    def test_b15_pg19_proc_macro_cfg_is_target_specific(self) -> None:
        self.write_pg19_workspace()
        self.append_fixture(f"{APP}/Cargo.toml", """[lib]
proc-macro = true
[[bin]]
name = "tool"
path = "tool.rs"
[[test]]
name = "external"
path = "external.rs"
""")
        self.write(f"{APP}/src/lib.rs", "mod nested;")
        self.write(f"{APP}/src/nested.rs", 'include!("included.rs");')
        for path, name in (
            ("src/included.rs", "library"), ("tool.rs", "binary"),
            ("external.rs", "explicit"), ("tests/auto.rs", "auto"),
        ):
            self.write(f"{APP}/{path}", f"""
#[cfg_attr(not(proc_macro), cfg(any()))]
#[test] #[ignore] fn macro_{name}() {{}}
#[cfg_attr(proc_macro, cfg(any()))]
#[test] #[ignore] fn ordinary_{name}() {{}}
#[cfg(all(proc_macro, custom_unknown_cfg))]
#[test] #[ignore] fn possible_{name}() {{}}""")
        expected = {"nested::macro_library", "ordinary_binary", "ordinary_explicit", "ordinary_auto"}
        self.assert_ignored_pg_tests("emby-app", expected)
        self.assertEqual(self.guard.ignored_test_inventory(self.root / APP, possible=True),
                         (expected | {"nested::possible_library"}, set()))

    def test_b15_pg19_ledger_rejects_disabled_or_conditional_ci_steps(self) -> None:
        ledger = self.write_pg19_workspace()
        self.assert_clean()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")

        def condition_step(name: str, condition: str) -> None:
            step = f"      - name: {name}\n"
            self.assertEqual(workflow.count(step), 1)
            self.write(CI_WORKFLOW, workflow.replace(step, f"{step}        if: {condition}\n"))

        conditions_without_coverage = (
            "true\n          && false",
            "${{ true }}\n          && false",
            "true\n          && github.ref == 'refs/heads/main'",
            "${{ 'false' }}",
        )
        for package in ("linlang-server", "emby-app"):
            step = f"Test {package} against PostgreSQL 19"
            for condition in ("true", "${{ true }}", "success()", "${{ success() }}"):
                with self.subTest(step=step, condition=condition):
                    condition_step(step, condition)
                    self.assert_clean()
            for condition in (
                "false", "${{ false }}", "'false'", '"false"', "0", "${{ 0 }}",
                "github.event_name == 'workflow_dispatch'", "|\n          ${{ false }}",
                *conditions_without_coverage,
            ):
                with self.subTest(step=step, condition=condition):
                    condition_step(step, condition)
                    self.assert_pg19_violation()

        main_only = "github.ref == 'refs/heads/main'"
        for condition in ("${{ false }}", main_only, *conditions_without_coverage):
            with self.subTest(step="create databases", condition=condition):
                condition_step("Create isolated test databases", condition)
                self.assert_pg19_violation()
        job = "  pg19-integration:\n"
        self.assertEqual(workflow.count(job), 1)
        for condition in ("false", "${{ false }}", main_only):
            with self.subTest(job="pg19-integration", condition=condition):
                self.write(CI_WORKFLOW, workflow.replace(job, f"{job}    if: {condition}\n"))
                self.assert_pg19_violation()

    def test_postgres_job_rejects_old_or_unpinned_server(self) -> None:
        self.write_pg19_workspace()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        for image in ("postgres:18-trixie", "postgres:latest"):
            with self.subTest(image=image):
                self.write(CI_WORKFLOW, workflow.replace("postgres:19-trixie", image))
                self.assert_pg19_errors(
                    "cannot check PostgreSQL workspace or workflow: pg19-integration requires postgres:19-trixie"
                )

    def test_b15_pg19_ledger_requires_independent_databases_per_package(self) -> None:
        ledger = self.write_pg19_workspace()
        # These suites share the job but have no historical server ledger entries.
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        workflow = workflow.replace("for db in ", "for db in linlang_db_unit_test linlang_ci_integration_test ")
        url = "postgres://linlang:password@127.0.0.1:5432/"
        workflow += f"""
      - name: Test database repositories against PostgreSQL 19
        env:
          TEST_DATABASE_URL: {url}linlang_db_unit_test
          DATABASE_URL: {url}linlang_db_unit_test
        run: cargo test --package emby-db --locked -- --ignored

      - name: Test API integration against PostgreSQL 19
        env:
          TEST_DATABASE_URL: {url}linlang_ci_integration_test
        run: cargo test --package emby-integration-tests --locked -- --include-ignored"""
        self.write(CI_WORKFLOW, workflow)
        self.assert_clean()

        # Change only the URL paths, keeping the database creation loop intact.
        server = "/linlang_ci_server_test"
        for case, original, replacement in (
            ("integration shares server", "/linlang_ci_integration_test", server),
            ("db shares server", "/linlang_db_unit_test", server),
            ("divergent URLs", f" DATABASE_URL: {url}linlang_db_unit_test",
             f" DATABASE_URL: {url}linlang_ci_server_test"),
            ("integration uses template", "/linlang_ci_integration_test", "/linlang_ci_test"),
        ):
            with self.subTest(case=case):
                self.assertIn(original, workflow)
                self.write(CI_WORKFLOW, workflow.replace(original, replacement))
                self.assert_pg19_violation()

        with self.subTest(case="app and server groups share a database"):
            ledger["ci_groups"]["app"]["database"] = "linlang_ci_server_test"
            self.write(PG19_LEDGER, json.dumps(ledger, indent=2))
            self.write(CI_WORKFLOW, workflow.replace("/linlang_ci_app_test", server))
            self.assert_pg19_violation()

    def test_b15_pg19_ledger_rejects_workspace_wide_ignored_invocations(self) -> None:
        ledger = self.write_pg19_workspace()
        self.write_excluded_ignored_tests()
        workflow = (self.root / CI_WORKFLOW).read_text(encoding="utf-8")
        workflow = workflow.replace("for db in ", "for db in linlang_ci_extra_test ")
        self.write(CI_WORKFLOW, workflow)
        self.assert_clean()

        def assert_unsafe_step(
            command: str, condition: str = "", database: str = "linlang_ci_extra_test",
        ) -> None:
            with self.subTest(command=command, condition=condition, database=database):
                gate = f"\n        if: {condition}" if condition else ""
                self.write(CI_WORKFLOW, workflow + f"""
      - name: Extra ignored tests{gate}
        env:
          TEST_DATABASE_URL: postgres://linlang:password@127.0.0.1:5432/{database}
        run: {command}""")
                self.assert_pg19_violation()

        workspace = "cargo test --workspace --locked -- --ignored"
        wildcard = "cargo test -p '*' --locked -- --ignored"
        for command in (
            workspace,
            "cargo test --all --locked -- --include-ignored",
            "cargo test --locked -- --ignored",
            "cargo test --workspace --exclude emby-integration-tests --locked -- --ignored",
            wildcard,
            "cargo test --package='*' --locked -- --ignored",
            "cargo test -p 'emby-*' --locked -- --ignored",
            "cargo test -p 'emby-app*' --locked -- --ignored",
            "cargo test -p 'emby-ap?' --locked -- --ignored",
            "cargo test --package emby-app@0.1.0 --locked -- --ignored",
            "cargo test --workspace --exclude 'emby-integration-*' --locked -- --ignored",
        ):
            assert_unsafe_step(command)

        assert_unsafe_step(workspace, "github.event_name == 'workflow_dispatch'")
        for condition in (
            "${{ 'false' }}", "\"${{ 'false' }}\"", "${{ '0' }}", "false", "${{ false }}",
        ):
            assert_unsafe_step(workspace, condition)
            assert_unsafe_step(wildcard, condition)

        # Exercise excluded tests and shared databases independently of broad selectors.
        assert_unsafe_step("cargo test -p emby-app --locked -- --ignored", "false")
        assert_unsafe_step(
            "cargo test -p emby-db --locked -- --ignored", "${{ false }}", "linlang_ci_server_test",
        )

    def test_repository_b15_pg19_ledger_is_complete_and_portable(self) -> None:
        root = self.guard.ROOT
        path = root / PG19_LEDGER
        self.assertTrue(path.is_file(), path)
        raw = path.read_bytes().decode("utf-8")
        ledger = json.loads(raw)
        self.assertEqual(ledger["wave"], "W5")
        self.assertEqual(raw, json.dumps(ledger, sort_keys=True, ensure_ascii=False, indent=2) + "\n")
        self.assertNotIn(str(root), raw)
        self.assertNotRegex(raw, r'"(?:/|[A-Za-z]:[\\/])')

        tests = ledger["tests"]
        self.assertEqual(len(tests), 28)
        self.assertEqual(ledger["origin_counts"], {SERVER_TESTS: 26, SCANNER_SERVICE: 2})
        self.assertCountEqual(
            [(entry["origin_file"], entry["origin_test"]) for entry in tests],
            [(SERVER_TESTS, name) for name in W0_SERVER_ORIGINS]
            + [(SCANNER_SERVICE, name) for name in W0_SCANNER_ORIGINS],
        )
        self.assertCountEqual(ledger["w1_migration_origins"], W1_MIGRATION_ORIGINS)
        destinations = [dest for entry in tests for dest in entry["destinations"]]
        server_tests = {dest["test"] for dest in destinations if dest["package"] == "linlang-server"}
        self.assertEqual(len(server_tests), 24)
        server_extra = {"tests::interrupted_library_scan_preserves_old_items_and_resumes_without_duplicates"}
        self.assertEqual(server_tests | server_extra, self.guard.collect_ignored_pg_tests(root, "linlang-server"))

        app_filter = ledger["ci_groups"]["app"]["filter"]
        self.assertEqual(app_filter, "tasks::pg19::")
        migrated = {dest["test"] for dest in destinations if dest["package"] == "emby-app"}
        self.assertEqual(len(migrated), 5)
        entries = [e for e in ledger["additional_tests"] if e["package"] == "emby-app"]
        additional = {entry["test"] for entry in entries}
        self.assertEqual(len(entries), 45)
        self.assertEqual([entry["test"] for entry in entries], sorted(additional))
        self.assertTrue(migrated.isdisjoint(additional))
        for entry in entries:
            self.assertEqual(entry, {
                "package": "emby-app", "test": entry["test"], "ci_group": "app",
                "environment": "TEST_DATABASE_URL", "kind": "pg19",
            })
        app_pg_tests = self.guard.collect_ignored_pg_tests(root, "emby-app")
        self.assertEqual(len(app_pg_tests), 50)
        self.assertEqual(migrated | additional, app_pg_tests)
        self.assertTrue(all(test.startswith(app_filter) for test in app_pg_tests))

        db_tests = self.guard.collect_ignored_pg_tests(root, "emby-db")
        self.assertEqual(len(db_tests), 28)
        self.assertIn("orm::schema_tests::target_schema_roundtrip", db_tests)
        self.assertEqual(ledger["additional_tests"], entries + [
            {"package": "emby-db", "test": test, "ci_group": "db",
             "environment": "TEST_DATABASE_URL", "kind": "pg19"}
            for test in sorted(db_tests)
        ] + [
            {"package": "linlang-server", "test": test, "ci_group": "server",
             "environment": "TEST_DATABASE_URL", "kind": "pg19"}
            for test in sorted(server_extra)
        ])

        # CI runs the full API suite on a separate database. Track new
        # regressions without duplicating its historical test inventory.
        regressions = ledger["integration_regressions"]
        self.assertEqual(len(regressions), 28)
        self.assertEqual(regressions, sorted(set(regressions)))
        integration = self.guard.collect_ignored_pg_tests(root, "emby-integration-tests")
        self.assertLessEqual(set(regressions), integration)

        self.assertEqual(len(ledger["excluded_tests"]), 2)
        for package in ("emby-core", "emby-clouddrive"):
            with self.subTest(package=package):
                self.assertEqual(self.guard.collect_ignored_pg_tests(root, package), set())
        self.assertEqual(list(self.guard.pg19_ledger_violations(root)), [])

    def test_repository_b15_baseline_snapshot_is_complete_and_portable(self) -> None:
        root = self.guard.ROOT
        path = root / B15_BASELINE
        self.assertTrue(path.is_file(), path)
        raw = path.read_bytes().decode("utf-8")
        snapshot = json.loads(raw)
        self.assertEqual(snapshot["wave"], "W5")
        self.assertEqual(raw, json.dumps(snapshot, sort_keys=True, ensure_ascii=False, indent=2) + "\n")
        self.assertNotIn(str(root), raw)
        self.assertNotRegex(raw, r'"(?:/|[A-Za-z]:[\\/])')

        self.assertEqual(snapshot["state_fields"], {"AppState": [], "ApiState": []})
        self.assertEqual(snapshot["route_edges"], {})
        self.assertEqual(len(snapshot["production_packages"]), 16)
        self.assertCountEqual(snapshot["production_packages"], W0_DEPENDENCIES)
        self.assertEqual(len(snapshot["production_edges"]), 48)
        self.assertCountEqual(map(tuple, snapshot["production_edges"]), W0_PRODUCTION_EDGES)
        audit = snapshot["manual_audit"]
        self.assertIsInstance(audit["limitations"], list)
        self.assertTrue(audit["limitations"])
        self.assertIsInstance(audit["candidates"], dict)
        with self.subTest(check="manual audit counts"):
            for site, reasons in audit["candidates"].items():
                self.assertEqual(len(site.split(" / ")), 3, site)
                self.assertIsInstance(reasons, dict, site)
                self.assertTrue(reasons, site)
                for reason, count in reasons.items():
                    self.assertIsInstance(reason, str, site)
                    self.assertTrue(reason.strip(), site)
                    self.assertIs(type(count), int, site)
                    self.assertGreater(count, 0, site)
        for symbol in ("parse_user_uuid", "require_user_scope"):
            self.assertNotIn(f"sessions / users / {symbol}", snapshot["route_edges"])
        self.assertEqual(snapshot["state_uses"], {})
        for section in ("state_uses", "route_edges"):
            self.assertIsInstance(snapshot[section], dict)
            for key, entry in snapshot[section].items():
                self.assertGreater(entry["count"], 0, key)
                self.assertTrue(entry["wave"], key)
        pairs = set()
        for key in snapshot["route_edges"]:
            source, target, symbol = key.split(" / ")
            self.assertTrue(symbol, key)
            pairs.add((source, target))
        self.assertFalse({(a, b) for a, b in pairs if (b, a) in pairs})
        self.assertEqual(list(self.guard.b15_violations(root)), [])

    def test_clean_workspace(self) -> None:
        self.write(f"{APP}/Cargo.toml", """\
[package]
name = "emby-app"
[dependencies]
tar.workspace = true
quick-xml = "0.41"
flate2 = { workspace = true }
[features]
axum = []
""")
        self.write(f"{API}/Cargo.toml", '[dependencies]\naxum = "0.8"\ntower-http = "0.7"')
        self.write("crates/emby-server/Cargo.toml", "[dependencies]\nemby-api.workspace = true")
        self.write(f"{ROUTES}/items.rs", "use sqlx_helper::Row;")
        self.write(f"{APP}/src/http.rs", "use tower_service::Service; use my_axum::Json;")
        self.assert_clean()

    def test_requires_app_manifest(self) -> None:
        path = f"{APP}/Cargo.toml"
        (self.root / path).unlink()
        self.assert_violation(path, 1, "emby-app-manifest")

    def test_dockerfile_requires_each_crate_manifest_and_placeholder(self) -> None:
        self.write("Cargo.toml", f'[workspace]\nmembers = ["{APP}", "crates/server"]')
        self.assert_clean()  # A workspace without a Dockerfile has no cache layer.
        server = '''COPY crates/server/Cargo.toml crates/server/
RUN mkdir -p crates/server/src && \\
    echo "fn main() {}" > crates/server/src/main.rs'''
        copy = f"COPY {APP}/Cargo.toml {APP}/"
        stub = f'RUN echo "pub fn placeholder() {{}}" > {APP}/src/lib.rs'
        self.write(DOCKERFILE, f"{server}\n{copy}\n{stub}\nRUN cargo build")
        self.assert_clean()

        for missing, source in (
            ("COPY", f"{server}\n# {copy}\n{stub}"),
            ("COPY", f"{server}\nCOPY {APP}/Cargo.toml crates/server/\n{stub}"),
            ("placeholder", f'{server}\n{copy}\n# {stub}\nRUN echo "> {APP}/src/lib.rs"'),
        ):
            with self.subTest(source=source):
                self.write(DOCKERFILE, f"{source}\nRUN cargo build")
                status, output = self.run_guard()
                self.assertEqual(status, 1, output)
                self.assertIn(f"{DOCKERFILE}:1: {DOCKER_RULE}: missing {missing}", output)
                self.assertIn(APP, output)
                self.assertIn("1 violations", output)

        self.write(DOCKERFILE, f"{server}\nRUN cargo build")
        status, output = self.run_guard()
        self.assertEqual(status, 1, output)
        self.assertEqual(output.count(f": {DOCKER_RULE}: "), 2, output)
        self.assertIn(f"{APP}/Cargo.toml", output)
        self.assertIn(f"{APP}/src/lib.rs", output)

    def test_dockerfile_requires_tests_manifest_and_integration_placeholder(self) -> None:
        self.write("Cargo.toml", '[workspace]\nmembers = ["tests"]')
        copy = "COPY tests/Cargo.toml tests/"
        stub = 'echo "" > tests/integration.rs'
        self.write(DOCKERFILE, f"{copy}\nRUN {stub} && cargo build")
        self.assert_clean()
        for missing, source in (
            ("tests/Cargo.toml", f"RUN {stub} && cargo build"),
            ("tests/integration.rs", f"{copy}\nRUN cargo build"),
            ("tests/integration.rs", f"{copy}\nRUN cargo build && {stub}"),
        ):
            with self.subTest(source=source):
                self.write(DOCKERFILE, source)
                status, output = self.run_guard()
                self.assertEqual(status, 1, output)
                self.assertIn(f"{DOCKER_RULE}: missing", output)
                self.assertIn(missing, output)
                self.assertIn("1 violations", output)

    def test_dockerfile_only_counts_copies_in_stage_before_first_build(self) -> None:
        self.write("Cargo.toml", f'[workspace]\nmembers = ["{APP}"]')
        copy = f"COPY {APP}/Cargo.toml {APP}/"
        builder = f'FROM rust AS builder\nRUN echo "" > {APP}/src/lib.rs && cargo build'
        for source in (
            f"{builder}\n{copy}\nRUN cargo build --release",
            f"{builder}\nFROM scratch AS runtime\n{copy}",
            f"FROM node AS web-builder\n{copy}\n{builder}",
        ):
            with self.subTest(source=source):
                self.write(DOCKERFILE, source)
                status, output = self.run_guard()
                self.assertEqual(status, 1, output)
                self.assertIn(f"{DOCKER_RULE}: missing {copy}", output)
                self.assertIn("1 violations", output)

    def test_repository_dockerfile_covers_workspace_before_first_build(self) -> None:
        root = self.guard.ROOT
        self.assertTrue((root / DOCKERFILE).is_file())
        workspace = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]
        self.assertEqual(list(self.guard.dockerfile_violations(root, workspace)), [])

    def test_dockerfile_without_build_has_no_cache_stage(self) -> None:
        self.write("Cargo.toml", f'[workspace]\nmembers = ["{APP}"]')
        self.write(DOCKERFILE, f'''FROM rust AS builder
COPY {APP}/Cargo.toml {APP}/
RUN echo "" > {APP}/src/lib.rs
# RUN cargo build
RUN echo "cargo build"''')
        self.assert_violation(DOCKERFILE, 1, DOCKER_RULE)

    def test_dockerfile_expands_workspace_globs_and_exclusions(self) -> None:
        self.write("Cargo.toml", """[workspace]
members = ["crates/*", "tools/*"]
exclude = ["crates/emby-db"]""")
        cache = "\n".join(
            f"COPY {member}/Cargo.toml {member}/\n"
            f"RUN echo 'pub fn placeholder() {{}}' > {member}/src/lib.rs"
            for member in (APP, API)
        )
        self.write(DOCKERFILE, f"{cache}\nRUN cargo build")
        self.assert_clean()
        self.write("tools/new/Cargo.toml", "[dependencies]")
        self.write(DOCKERFILE, f"{cache}\nCOPY tools/new/Cargo.toml tools/new/\nRUN cargo build")
        self.assert_violation(DOCKERFILE, 1, DOCKER_RULE)

    def test_app_manifest_rejects_http_and_upper_layers(self) -> None:
        path = f"{APP}/Cargo.toml"
        for table, dependency in (
            ("dependencies", 'axum = "0.8"'),
            ("dependencies", "tower-http.workspace = true"),
            ("dependencies", 'web = { package = "axum", version = "0.8" }'),
            ("dev-dependencies", "tower = { workspace = true }"),
            ("build-dependencies", 'emby-api = { path = "../emby-api" }'),
            ("target.'cfg(unix)'.dependencies", 'server = { package = "linlang-server" }'),
        ):
            with self.subTest(dependency=dependency):
                self.write(path, f"# Dependencies\n[{table}]\n{dependency}")
                self.assert_violation(path, 3, "emby-app-manifest")

    def test_api_manifest_rejects_database_archives_xml_and_server(self) -> None:
        path = f"{API}/Cargo.toml"
        for name in ("sqlx", "flate2", "tar", "quick-xml", "linlang-server"):
            with self.subTest(name=name):
                self.write(path, f"[dependencies]\n{name} = {{ workspace = true }}")
                self.assert_violation(path, 2, "emby-api-manifest")
        self.write(path, """\
[dependencies]
db = "1"
[target.'cfg(windows)'.dev-dependencies]
db = { package = "sqlx", version = "0.9" }
""")
        self.assert_violation(path, 4, "emby-api-manifest")

    def test_archive_rejects_runtime_database_and_http_dependencies(self) -> None:
        manifest = "crates/emby-archive/Cargo.toml"
        source = "crates/emby-archive/src/lib.rs"
        for package in ("tokio", "sqlx", "sea-orm", "axum", "tower", "tower-http", "reqwest", "emby-db"):
            with self.subTest(package=package):
                self.write(manifest, f'[dependencies]\nalias = {{ package = "{package}" }}')
                self.assert_violation(manifest, 2, "lower-crate-dag")
                self.write(manifest, "[dependencies]")
                self.write(source, f'use {package.replace("-", "_")} as alias;')
                self.assert_violation(source, 1, "archive-domain")
                self.write(source, "")

    def test_all_lower_crates_reject_upward_dependencies(self) -> None:
        for crate in (
            "emby-archive",
            "emby-core", "emby-dto", "emby-db", "emby-media", "emby-scanner",
            "emby-metadata", "emby-library", "emby-scraping", "emby-clouddrive", "emby-cover-render",
        ):
            path = f"crates/{crate}/Cargo.toml"
            for package in ("emby-app", "emby-api", "linlang-server"):
                with self.subTest(crate=crate, package=package):
                    self.write(path, f'[dependencies]\n{package} = {{ path = "../{package}" }}')
                    self.assert_violation(path, 2, "lower-crate-dag")
            self.write(path, "[dependencies]")
        path = "crates/emby-core/Cargo.toml"
        self.write(path, """\
[target.'cfg(unix)'.build-dependencies.adapter]
package = "emby-api"
path = "../emby-api"
""")
        self.assert_violation(path, 1, "lower-crate-dag")

    def test_inherited_workspace_alias_only_applies_when_used(self) -> None:
        self.write("Cargo.toml", '[workspace.dependencies]\nweb = { package = "axum" }')
        self.assert_clean()
        path = f"{APP}/Cargo.toml"
        self.write(path, "[dev-dependencies]\nweb.workspace = true")
        self.assert_violation(path, 2, "emby-app-manifest")

    def test_api_rejects_production_sqlx_paths_and_imports(self) -> None:
        path = f"{API}/src/nested/service.rs"
        for source in (
            'fn fetch() { sqlx::query("select 1"); }',
            "use sqlx;",
            "pub use ::sqlx as db;",
            "extern crate sqlx as db;",
            "use {std::io, sqlx as db};",
            "use r#sqlx /* comment */ ::\n    PgPool;",
            "#[sqlx::query] fn fetch() {}",
        ):
            with self.subTest(source=source):
                self.write(path, f"// use sqlx;\n{source}")
                self.assert_violation(path, 2, "emby-api-no-sqlx")

    def test_ignores_nested_comments_and_literals_in_both_crates(self) -> None:
        source = r'''// use sqlx; use tower;
/* outer /* nested */ extern crate axum; sqlx::query(); */
fn examples<'a>(value: &'a str) {
    let quoted = "\" sqlx::query // axum::Json";
    let raw = r##"sqlx::query("x") "# tower_http::trace"##;
    let bytes = br#"use tower; extern crate sqlx;"#;
    let chars = ('"', b'{', '\u{7d}');
}'''
        for crate in (API, APP):
            self.write(f"{crate}/src/examples.rs", source)
        self.assert_clean()

    def test_api_skips_only_test_items_and_preserves_lines(self) -> None:
        path = f"{ROUTES}/nested.rs"
        source = r'''#[cfg(all(unix, test))]
#[allow(dead_code)]
pub(crate) mod tests {
    fn nested() { let _ = ('}', r#"}"#); sqlx::query("x"); }
}
#[cfg(test)] use sqlx::{PgPool, Row};
#[test] fn example() { use sqlx; }
mod local { #![cfg(test)] extern crate sqlx; }
#[cfg(test)] fn helper(x: [u8; 2]) { sqlx::query("y"); }'''
        self.write(path, source)
        self.write_routes("mod items { #[cfg(test)] mod tests; }")
        self.write(f"{ROUTES}/items/tests.rs", "use sqlx;")
        self.assert_clean()
        for cfg in ("not(test)", "any(test, unix)"):
            with self.subTest(cfg=cfg):
                self.write(path, f"{source}\n#[cfg({cfg})]\nuse sqlx;")
                self.assert_violation(path, 11, "emby-api-no-sqlx")

    def test_api_test_filenames_alone_never_exempt_production(self) -> None:
        for declaration, file in (
            ("mod tests;", "tests.rs"),
            ("pub(crate) mod test_mock;", "test_mock.rs"),
            ("mod tests { mod helper; }", "tests/helper.rs"),
            ("", "tests/orphan.rs"),
        ):
            with self.subTest(file=file):
                self.write_routes(declaration)
                path = f"{ROUTES}/{file}"
                self.write(path, "use sqlx::Row;")
                self.assert_violation(path, 1, "emby-api-no-sqlx")
                self.write(path, "#[expect(clippy::cognitive_complexity)] fn f() {}")
                self.assert_violation(path, 1, CEILING_RULE, ceiling=0)
                self.write(path, "")

    def test_api_external_test_modules_inherit_parent_gates(self) -> None:
        self.write_routes("#[cfg(test)] pub(crate) mod tests;\nmod service;")
        self.write(f"{ROUTES}/tests.rs", "mod helper;\nuse sqlx::Row;")
        self.write(f"{ROUTES}/tests/helper.rs", "#[expect(clippy::cognitive_complexity)] fn f() {}")
        self.write(f"{ROUTES}/service.rs", "#[cfg(all(test, unix))] mod fixtures;")
        self.write(f"{ROUTES}/service/fixtures/mod.rs", "mod db;")
        self.write(f"{ROUTES}/service/fixtures/db.rs", "use sqlx;")
        self.assert_clean(ceiling=0)

    def test_api_any_production_declaration_wins_even_across_roots(self) -> None:
        self.write(f"{API}/src/lib.rs", "#[cfg(test)] mod tests;")
        self.write(f"{API}/src/tests/mod.rs", "mod helper;")
        path = f"{API}/src/tests/helper.rs"
        self.write(path, "use sqlx::Row;")
        self.assert_clean()
        for gate in (
            "", "#[cfg(not(test))]", "#[cfg(any(test, unix))]",
            "#[cfg_attr(test, allow(dead_code))]",
        ):
            with self.subTest(gate=gate):
                self.write(f"{API}/src/main.rs", f"{gate} mod tests;")
                self.assert_violation(path, 1, "emby-api-no-sqlx")

    def test_api_test_only_path_does_not_exempt_default_module(self) -> None:
        self.write_routes('#[cfg_attr(test, path = "test_mock.rs")] mod service;')
        self.write(f"{ROUTES}/test_mock.rs", "use sqlx;")
        self.assert_clean()
        path = f"{ROUTES}/service.rs"
        self.write(path, "use sqlx;")
        self.assert_violation(path, 1, "emby-api-no-sqlx")
        self.write(path, "")
        self.write_routes('#[cfg(test)] mod test_mock;\n#[path = r#"../routes/test_mock.rs"#] mod live;')
        self.assert_violation(f"{ROUTES}/test_mock.rs", 1, "emby-api-no-sqlx")

    def test_api_module_gates_respect_scope_and_ignore_quoted_declarations(self) -> None:
        self.write_routes('''mod tests {
    #![cfg(test)]
    mod helper;
}
// #[cfg(test)] mod test_mock;
const EXAMPLE: &str = "#[cfg(test)] mod test_mock;";''')
        self.write(f"{ROUTES}/tests/helper.rs", "use sqlx;")
        self.assert_clean()
        path = f"{ROUTES}/test_mock.rs"
        self.write(path, "use sqlx;")
        self.assert_violation(path, 1, "emby-api-no-sqlx")

    def test_app_rejects_http_in_external_test_module(self) -> None:
        self.write(f"{APP}/src/lib.rs", "#[cfg(test)] mod tests;")
        path = f"{APP}/src/tests.rs"
        self.write(path, "use axum::Json;")
        self.assert_violation(path, 1, "emby-app-no-http")

    def test_test_only_attributes_do_not_hide_production_code(self) -> None:
        path = f"{ROUTES}/handler.rs"
        self.write(path, """\
mod helpers {
    #![allow(clippy::cognitive_complexity)]
    #![cfg(test)]
    use sqlx;
}
#[cfg_attr(test, sqlx::test)]
fn handler() {}
""")
        self.assert_clean(ceiling=0)
        self.write(path, "#[cfg_attr(test, allow(dead_code))]\nfn handler() { use sqlx; }")
        self.assert_violation(path, 2, "emby-api-no-sqlx")

    def test_app_rejects_http_even_in_tests(self) -> None:
        path = f"{APP}/src/nested/tests.rs"
        for crate in ("axum", "tower", "tower_http"):
            for source in (
                f"use {crate}::Service;",
                f"use {crate} as alias;",
                f"extern crate {crate};",
                f"fn helper() {{ {crate}::build(); }}",
            ):
                with self.subTest(source=source):
                    self.write(path, f"#[cfg(test)] mod tests {{\n{source}\n}}")
                    self.assert_violation(path, 2, "emby-app-no-http")

    def test_reports_all_manifest_and_source_violations(self) -> None:
        self.write(f"{APP}/Cargo.toml", '[dependencies]\naxum = "0.8"\ntower = "0.5"')
        self.write(f"{APP}/src/lib.rs", "fn live() { axum::Json(()); }")
        self.write(f"{APP}/src/tests.rs", "use tower_http::trace;")
        status, output = self.run_guard()
        self.assertEqual(status, 1, output)
        self.assertIn(f"{APP}/Cargo.toml:2: emby-app-manifest: ", output)
        self.assertIn(f"{APP}/Cargo.toml:3: emby-app-manifest: ", output)
        self.assertIn(f"{APP}/src/lib.rs:1: emby-app-no-http: ", output)
        self.assertIn(f"{APP}/src/tests.rs:1: emby-app-no-http: ", output)
        self.assertIn("4 violations", output)

    def test_route_ceiling_is_shared_across_files_and_inclusive(self) -> None:
        self.write(f"{ROUTES}/a.rs", "#[expect(clippy::cognitive_complexity)] fn a() {}")
        path = f"{ROUTES}/b/items.rs"
        for attribute in (
            "#[expect(clippy::cognitive_complexity)]",
            "#[allow(clippy::cognitive_complexity)]",
            "#[expect(dead_code, clippy::cognitive_complexity)]",
            "#[cfg_attr(not(test), allow(clippy::cognitive_complexity))]",
            '#[allow(\n clippy::foo, clippy /* gap */ :: cognitive_complexity,\n reason = "x")]',
        ):
            with self.subTest(attribute=attribute):
                self.write(path, f"// route\n{attribute}\nfn b() {{}}")
                self.assert_clean(ceiling=2)
                self.assert_violation(path, 2, CEILING_RULE, ceiling=1)

    def test_ceiling_ignores_tests_other_lints_literals_and_non_routes(self) -> None:
        self.write_routes("mod a;\n#[cfg(test)] mod tests;")
        self.write(f"{ROUTES}/a.rs", r'''// #[expect(clippy::cognitive_complexity)]
/* #[allow(clippy::cognitive_complexity)] */
const EXAMPLE: &str = r#"#[allow(clippy::cognitive_complexity)]"#;
#[allow(dead_code, reason = "clippy::cognitive_complexity")] fn a() {}
#[expect(clippy::cognitive_complexity)] #[cfg(test)] fn b() {}
#[cfg(test)] mod tests { #[allow(clippy::cognitive_complexity)] fn c() {} }
#[cfg_attr(test, allow(clippy::cognitive_complexity))] fn d() {}
''')
        for path in (f"{API}/src/other.rs", f"{APP}/src/routes/a.rs", f"{ROUTES}/tests.rs"):
            self.write(path, "#[allow(clippy::cognitive_complexity)] fn f() {}")
        self.assert_clean(ceiling=0)

    def test_default_route_ceiling_counts_each_attribute(self) -> None:
        path = f"{ROUTES}/a.rs"
        limit = self.guard.MAX_API_ROUTE_COMPLEXITY_EXEMPTIONS
        attribute = "#[allow(clippy::cognitive_complexity)]\n"
        self.write(path, attribute * limit + "fn f() {}")
        self.assert_clean()
        self.write(path, attribute * (limit + 1) + "fn f() {}")
        self.assert_violation(path, limit + 1, CEILING_RULE)

    def test_sea_orm_encapsulated_strictly_in_emby_db(self) -> None:
        self.write("crates/emby-db/Cargo.toml", "[dependencies]\nsqlx.workspace = true\nsea-orm.workspace = true")
        self.write("crates/emby-db/src/lib.rs", "use sea_orm::EntityTrait;")
        self.assert_clean()

        for crate, rule in (
            ("emby-app", "emby-app-manifest"),
            ("emby-api", "emby-api-manifest"),
            ("emby-core", "lower-crate-dag"),
            ("emby-server", "emby-server-manifest"),
        ):
            manifest = f"crates/{crate}/Cargo.toml"
            previous = (self.root / manifest).read_text(encoding="utf-8") if (self.root / manifest).exists() else None
            self.write(manifest, "[dependencies]\nsea-orm = { workspace = true }")
            self.assert_violation(manifest, 2, rule)
            if previous is None:
                (self.root / manifest).unlink()
            else:
                (self.root / manifest).write_text(previous, encoding="utf-8")

        for crate, rule in (
            ("emby-app", "emby-app-no-http"),
            ("emby-api", "emby-api-no-sqlx"),
            ("emby-core", "non-db-no-sea-orm"),
            ("emby-server", "non-db-no-sea-orm"),
        ):
            src_path = f"crates/{crate}/src/leak.rs"
            self.write(src_path, "use sea_orm::EntityTrait;")
            self.assert_violation(src_path, 1, rule)
            (self.root / src_path).unlink()

        self.write("tests/Cargo.toml", "[dependencies]\nsea-orm = { workspace = true }")
        self.assert_violation("tests/Cargo.toml", 2, "tests-manifest")
        (self.root / "tests/Cargo.toml").unlink()

        self.write("tests/leak_test.rs", "use sea_orm::EntityTrait;")
        self.assert_violation("tests/leak_test.rs", 1, "tests-no-sea-orm")
        (self.root / "tests/leak_test.rs").unlink()

    def test_app_forbids_sqlx_api_forbids_db_tx_and_migrated_repos_enforce_guards(self) -> None:
        self.write(f"{APP}/Cargo.toml", "[dependencies]\nsqlx = { workspace = true }")
        self.assert_violation(f"{APP}/Cargo.toml", 2, "emby-app-manifest")
        self.write(f"{APP}/Cargo.toml", '[dependencies]\nemby-db = { path = "../emby-db" }')

        self.write(f"{APP}/src/leak.rs", "use sqlx::PgPool;")
        self.assert_violation(f"{APP}/src/leak.rs", 1, "emby-app-no-http")
        (self.root / f"{APP}/src/leak.rs").unlink()

        self.write(f"{ROUTES}/tx_leak.rs", "async fn f() { let _ = emby_db::begin_tx(todo!()); }")
        self.assert_violation(f"{ROUTES}/tx_leak.rs", 1, "emby-api-no-db-tx")
        (self.root / f"{ROUTES}/tx_leak.rs").unlink()

        repo_file = "crates/emby-db/src/repo/settings.rs"
        self.write(repo_file, 'fn f() { let _ = sqlx::query("SELECT 1"); }')
        self.assert_violation(repo_file, 1, "migrated-repo-no-sqlx")

        self.write(
            repo_file,
            'fn f() { let _ = Statement::from_sql_and_values(DbBackend::Postgres, "SELECT 1", []); }',
        )
        self.assert_violation(repo_file, 1, "repo-raw-sql-guard")

        self.write(
            repo_file,
            "// arch-guard: allow-raw-sql(unit test fixture)\n"
            'fn f() { let _ = Statement::from_sql_and_values(DbBackend::Postgres, "SELECT 1", []); }',
        )
        self.assert_clean()
        (self.root / repo_file).unlink()

    def test_sqlx_lockout_covers_models_repos_and_projections(self) -> None:
        for relative in (
            "models.rs", "repo/mod.rs", "repo/future_feature.rs",
            "repo/future_feature/sub.rs", "repo/items/write/new_op.rs",
            "projections/media_item.rs", "projections/future_feature/sub.rs",
        ):
            path = f"crates/emby-db/src/{relative}"
            for source in (
                'fn f() { sqlx::query("SELECT 1"); }',
                'fn f() { sqlx::query_scalar_unchecked!("SELECT 1"); }',
                "use sqlx::{query_as_with as fetch, PgPool};",
                "use sqlx::AssertSqlSafe;",
                'use sqlx as pg; fn f() { pg::QueryBuilder::new(""); }',
                '#[derive(sqlx::FromRow)] struct Row {}',
                "type Tx = sqlx::Transaction<'static, sqlx::Postgres>;",
                "use sqlx::Executor as _;",
                '#[cfg(test)] fn f() { trusted_sql!("SELECT 1"); }',
            ):
                with self.subTest(relative=relative, source=source):
                    self.write(path, source)
                    self.assert_violation(path, 1, "migrated-repo-no-sqlx")
            self.write(path, "")

    def test_migrated_code_allows_only_sqlx_pgpool(self) -> None:
        for relative in ("models.rs", "repo/feature.rs", "projections/mod.rs"):
            path = f"crates/emby-db/src/{relative}"
            for source in (
                "use sqlx as pg;",
                "use sqlx as pg; use self::pg::query as run; fn f() { run(\"SELECT 1\"); }",
                "use sqlx::postgres::*;",
                "use sqlx::{self, PgPool};",
                "use ::sqlx::Row;",
                "type T = sqlx::postgres::PgConnectOptions;",
                "fn f() -> sqlx::Result<()> { todo!() }",
                "fn f(_: sqlx::Error) {}",
                "extern crate sqlx as db;",
            ):
                with self.subTest(relative=relative, source=source):
                    self.write(path, source)
                    self.assert_violation(path, 1, "migrated-repo-no-sqlx")
            self.write(path, 'use sqlx::{PgPool as Pool}; fn pool() { Pool::connect_lazy(""); }')
            self.assert_clean()

    def test_public_sqlx_aliases_are_resolved_across_files(self) -> None:
        src = "crates/emby-db/src"
        child = f"{src}/repo/foo.rs"
        for item in ("Error", "Result", "Executor", "Transaction", "postgres::PgConnectOptions"):
            self.write(f"{src}/repo/mod.rs", f"use sqlx::{item} as DbError; mod foo;")
            for prefix in ("super", "crate::repo"):
                with self.subTest(item=item, prefix=prefix):
                    self.write(child, f"pub fn f() -> {prefix}::DbError {{ todo!() }}")
                    self.assert_violation(child, 1, "emby-db-no-public-sqlx")
        self.write(child, "pub struct Config { pub conn: Option<super::DbError> }")
        self.assert_violation(child, 1, "emby-db-no-public-sqlx")
        self.write(f"{src}/orm.rs", "use sqlx as pg; type Failure = pg::Error;")
        self.write(f"{src}/repo/mod.rs", "use crate::orm::Failure as DbError; mod foo;")
        self.write(child, "use super::DbError as Failure;\npub fn f() -> Failure { todo!() }")
        self.assert_violation(child, 2, "emby-db-no-public-sqlx")
        self.write(f"{src}/repo/mod.rs", "mod foo;")
        self.write(child, "pub fn f() -> std::io::Error { todo!() }")
        self.assert_clean()

    def test_raw_sql_requires_one_real_comment_per_call_across_db(self) -> None:
        src = "crates/emby-db/src"
        for relative in (
            "orm.rs", "pool.rs", "projections/media_item.rs", "lib.rs", "models.rs",
            "entities/generated.rs",
        ):
            path = f"{src}/{relative}"
            with self.subTest(relative=relative):
                call = 'Statement::from_string(DbBackend::Postgres, "SELECT 1");'
                self.write(path, call)
                self.assert_violation(path, 1, "repo-raw-sql-guard")
                self.write(path, 'let s = "// arch-guard: allow-raw-sql(fake)";\n' + call)
                self.assert_violation(path, 2, "repo-raw-sql-guard")
                self.write(path, "// arch-guard: allow-raw-sql(first)\n" + call +
                           '\nconn.execute_unprepared("SELECT 2");')
                self.assert_violation(path, 3, "repo-raw-sql-guard")
                self.write(path, "// arch-guard: allow-raw-sql(fixture)\n" + call)
                self.assert_clean()

    def test_public_seaorm_projections_are_forbidden(self) -> None:
        for relative in ("models.rs", "repo/images.rs", "repo/nested/rows.rs", "lib.rs", "pool.rs"):
            path = f"crates/emby-db/src/{relative}"
            for derive in ("FromQueryResult", "sea_orm::DerivePartialModel"):
                with self.subTest(relative=relative, derive=derive):
                    self.write(path, f"#[derive(Debug, {derive})] pub struct Output {{}}")
                    self.assert_violation(path, 1, "emby-db-no-public-sea-orm")
                    self.write(path, f"#[derive({derive})] pub(crate) struct Internal {{}}")
                    self.assert_clean()
            self.write(path, "use sea_orm::FromQueryResult as Decode;\n#[derive(Decode)] pub struct Row;")
            self.assert_violation(path, 2, "emby-db-no-public-sea-orm")
            self.write(path, "")

    def test_emby_db_rejects_qualified_local_sqlx_aliases(self) -> None:
        path = "crates/emby-db/src/repo/mod.rs"
        for prefix in ("self", "crate::repo", "super", "super::super::repo"):
            for item in ("Error", "Result", "Transaction", "Executor"):
                with self.subTest(prefix=prefix, item=item):
                    self.write(
                        path,
                        f"use sqlx::{item} as Db{item};\n"
                        f"pub fn bad() -> {prefix}::Db{item} {{ todo!() }}",
                    )
                    self.assert_violation(path, 2, "emby-db-no-public-sqlx")

    def test_emby_db_allows_foreign_paths_with_same_name_as_sqlx_alias(self) -> None:
        self.write("crates/emby-db/src/orm.rs", """\
use sqlx::{Error, Result};
pub fn read() -> std::result::Result<(), std::io::Error> { todo!() }""")
        self.assert_clean()

    def test_emby_db_rejects_public_sqlx_types(self) -> None:
        path = "crates/emby-db/src/repo/other.rs"
        for source in (
            "pub fn bad_one() -> sqlx::Result<()> { todo!() }",
            "pub fn bad_two() -> Result<(), sqlx::Error> { todo!() }",
            "pub async fn bad<E: sqlx::Executor<'static>>(db: E) {}",
            "use sqlx as pg; pub type Tx = pg::Transaction<'static, pg::Postgres>;",
            "use sqlx::{Error as DbError}; pub fn bad() -> DbError { todo!() }",
            "pub use sqlx::Result as DbResult;",
        ):
            with self.subTest(source=source):
                self.write(path, source)
                self.assert_violation(path, 1, "emby-db-no-public-sqlx")

    def test_emby_db_validates_public_struct_fields_and_enum_payloads(self) -> None:
        path = "crates/emby-db/src/lib.rs"
        for declaration in (
            "pub struct Wrapper(pub TYPE);",
            "pub struct Mixed<T>(T, pub Result<(T, String), TYPE>);",
            "pub struct Nested(pub (crate::Id, TYPE));",
            "pub struct Named { pub value: Option<TYPE> }",
            "pub enum Event { Empty, Tx(TYPE) }",
            "pub enum Event { Named { id: u64, err: TYPE } }",
        ):
            for field_type, rule in (
                ("sea_orm::DatabaseTransaction", "emby-db-no-public-sea-orm"),
                ("TxAlias", "emby-db-no-public-sea-orm"),
                ("crate::entities::users::Model", "emby-db-no-public-sea-orm"),
                ("sqlx::Error", "emby-db-no-public-sqlx"),
                ("::sqlx::Error", "emby-db-no-public-sqlx"),
                ("Failure", "emby-db-no-public-sqlx"),
            ):
                with self.subTest(declaration=declaration, field_type=field_type):
                    self.write(
                        path,
                        "use sea_orm::DatabaseTransaction as TxAlias;\n"
                        "use sqlx::Error as Failure;\n" + declaration.replace("TYPE", field_type),
                    )
                    self.assert_violation(path, 3, rule)

    def test_emby_db_reports_each_public_enum_payload_at_its_own_line(self) -> None:
        path = "crates/emby-db/src/lib.rs"
        self.write(path, """pub enum Event {
    Tx(sea_orm::DatabaseTransaction),
    Named { err: sqlx::Error },
}""")
        self.assert_violation(path, 2, "emby-db-no-public-sea-orm")
        self.assert_violation(path, 3, "emby-db-no-public-sqlx")

    def test_emby_db_allows_opaque_structs_and_public_pool_payloads(self) -> None:
        self.write("crates/emby-db/src/lib.rs", """
use sea_orm::DatabaseTransaction;
pub struct DbTransaction(pub(crate) DatabaseTransaction);
pub struct Mixed(pub (usize, sqlx::PgPool), sqlx::Error, pub(super) DatabaseTransaction);
pub struct Named { pub r#type: String, pub pool: sqlx::PgPool, tx: DatabaseTransaction }
pub(crate) enum Internal { Tx(DatabaseTransaction), Named { err: sqlx::Error } }
pub enum Public { Tx(sqlx::PgPool), Named { pool: Option<sqlx::PgPool> } }
""")
        self.assert_clean()

    def test_emby_db_accepts_pool_and_private_sqlx_errors(self) -> None:
        self.write("crates/emby-db/src/repo/people.rs", """\
use sqlx::PgPool;
pub async fn read(pool: &PgPool) -> DbResult<()> { todo!() }
pub async fn write(pool: &sqlx::PgPool) -> DbResult<()> { todo!() }""")
        for module in ("orm", "pool"):
            self.write(f"crates/emby-db/src/{module}.rs", """\
use sqlx::Error;
pub fn convert() -> DbResult<()> { Err(sqlx::Error::RowNotFound.into()) }
pub(crate) fn private() -> Result<(), Error> { todo!() }""")
        self.assert_clean()

    def test_emby_db_rejects_public_from_row_on_all_models_and_repos(self) -> None:
        src = "crates/emby-db/src"
        for relative, source in (
            ("models.rs", "#[derive(Debug, FromRow)] pub struct MediaItemRow {}"),
            ("models.rs", "use sqlx::FromRow as Row; #[derive(Row)] pub struct MediaItemRow {}"),
            ("models.rs", "#[derive(FromRow)] pub struct LegacyRow {}"),
            ("repo/people.rs", "#[derive(Debug, FromRow)] pub struct PersonRow {}"),
            ("repo/items/query/sub.rs", "#[derive(sqlx::FromRow)] pub struct Item {}"),
        ):
            with self.subTest(relative=relative, source=source):
                path = f"{src}/{relative}"
                self.write(path, source)
                self.assert_violation(path, 1, "emby-db-no-public-sqlx")
                self.write(path, "")

    def test_emby_db_rejects_private_from_row_derives(self) -> None:
        for relative in ("models.rs", "repo/future_feature.rs", "repo/items/write/new_op.rs"):
            path = f"crates/emby-db/src/{relative}"
            for source in (
                "#[derive(Debug, FromRow)] struct Row {}",
                "#[derive(FromRow)] pub(crate) struct Row(i64);",
                "#[derive(Debug, crate::prelude::FromRow)] struct Row {}",
                "#[cfg_attr(feature = \"db\", derive(FromRow))] struct Row;",
                "#[cfg(test)] mod tests { #[derive(FromRow)] struct Row; }",
            ):
                with self.subTest(relative=relative, source=source):
                    self.write(path, source)
                    self.assert_violation(path, 1, "migrated-repo-no-sqlx")
            self.write(path, "")

    def test_pagination_and_visibility_are_guarded(self) -> None:
        for name in ("pagination.rs", "visibility.rs"):
            with self.subTest(name=name):
                path = f"crates/emby-db/src/repo/{name}"
                self.write(path, 'fn f() { sqlx::query("SELECT 1"); }')
                self.assert_violation(path, 1, "migrated-repo-no-sqlx")
                self.write(path, "")

    def test_emby_db_projections_must_stay_internal(self) -> None:
        db_lib = "crates/emby-db/src/lib.rs"
        self.write(db_lib, "pub mod projections;")
        self.assert_violation(db_lib, 1, "emby-db-no-public-sea-orm")

        self.write(db_lib, "pub(crate) mod projections;")
        self.write(
            "crates/emby-db/src/projections/media_item.rs",
            "pub fn build() -> sea_orm::sea_query::SelectStatement { todo!() }",
        )
        self.assert_clean()

        self.write(db_lib, "pub(crate) mod projections;\npub use projections::media_item::build;")
        self.assert_violation(db_lib, 2, "emby-db-no-public-sea-orm")

    def test_catches_raw_pool_begin_aliases_public_reexports_and_shared_raw_sql_guards(self) -> None:
        # 1. Historical baseline `state.db.begin().await?` in emby-api and `pool.begin().await?` in emby-app
        api_route = f"{ROUTES}/enhancements.rs"
        self.write(api_route, "async fn save(state: AppState) { let _tx = state.db.begin().await; }")
        self.assert_violation(api_route, 1, "emby-api-no-db-tx")
        (self.root / api_route).unlink()

        app_svc = f"{APP}/src/tracker.rs"
        self.write(app_svc, "async fn save(pool: Pool) { let _tx = pool.begin().await; }")
        self.assert_violation(app_svc, 1, "emby-app-no-raw-pool-tx")
        # Non-zero-arg domain `.begin(a, b)` must NOT false-positive:
        self.write(app_svc, "async fn run(stage: Stage) { stage.begin(1, 2).await; }")
        self.assert_clean()
        (self.root / app_svc).unlink()

        # 2. Aliased `use emby_db as db; db::begin_tx(...)` and grouped alias in emby-api
        self.write(api_route, "use {std::sync::Arc, emby_db as db};\nasync fn f() { let _ = db::begin_tx(todo!()); }")
        self.assert_violation(api_route, 2, "emby-api-no-db-tx")
        (self.root / api_route).unlink()

        # 3. Aliased `use sqlx as pg; pg::query(...)` and `sqlx::raw_sql(...)` in migrated repo
        repo_file = "crates/emby-db/src/repo/settings.rs"
        self.write(repo_file, 'use sqlx as pg;\nfn f() { let _ = pg::query("SELECT 1"); }')
        status, output = self.run_guard()
        self.assertEqual(status, 1, output)
        for line in (1, 2):
            self.assertIn(f"{repo_file}:{line}: migrated-repo-no-sqlx: ", output)

        self.write(repo_file, 'fn f() { let _ = sqlx::raw_sql("SELECT 1"); }')
        self.assert_violation(repo_file, 1, "migrated-repo-no-sqlx")
        self.write(repo_file, "")

        # 4. `emby-db` must not publicly re-export `sea_orm` or internal `entities`/`orm`
        db_lib = "crates/emby-db/src/lib.rs"
        db_entity = "crates/emby-db/src/entities/libraries.rs"
        self.write(db_entity, "use sea_orm::entity::prelude::*;\npub struct Model { pub r#type: String }")
        self.write(db_lib, "pub(crate) mod entities;\npub(crate) mod orm;\npub use orm::{DbTransaction, begin_tx};")
        self.assert_clean()

        self.write(db_lib, "pub use sea_orm::DatabaseConnection;")
        self.assert_violation(db_lib, 1, "emby-db-no-public-sea-orm")

        self.write(db_lib, "pub mod entities;")
        self.assert_violation(db_lib, 1, "emby-db-no-public-sea-orm")

        self.write(db_lib, "use sea_orm::DatabaseConnection;\npub fn leak() -> DatabaseConnection { todo!() }")
        self.assert_violation(db_lib, 2, "emby-db-no-public-sea-orm")
        (self.root / db_lib).unlink()
        (self.root / db_entity).unlink()

        # 5. Empty `allow-raw-sql()` reason and sharing a single guard comment across two raw SQL calls
        self.write(
            repo_file,
            "// arch-guard: allow-raw-sql(   )\n"
            'fn f() { let _ = Statement::from_sql_and_values(DbBackend::Postgres, "SELECT 1", []); }',
        )
        self.assert_violation(repo_file, 2, "repo-raw-sql-guard")

        self.write(
            repo_file,
            "// arch-guard: allow-raw-sql(first query only)\n"
            'fn f() {\n'
            '    let _ = Statement::from_sql_and_values(DbBackend::Postgres, "SELECT 1", []);\n'
            '    let _ = Statement::from_string(DbBackend::Postgres, "SELECT 2");\n'
            '}',
        )
        self.assert_violation(repo_file, 4, "repo-raw-sql-guard")
        (self.root / repo_file).unlink()

        # 6. Directory-backed migrated repo (`crates/emby-db/src/repo/<stem>/*.rs`) is also scanned
        dir_repo_file = "crates/emby-db/src/repo/settings/submod.rs"
        self.write(dir_repo_file, 'fn f() { let _ = sqlx::query("SELECT 1"); }')
        self.assert_violation(dir_repo_file, 1, "migrated-repo-no-sqlx")
        (self.root / dir_repo_file).unlink()


if __name__ == "__main__":
    unittest.main()
