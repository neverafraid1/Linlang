#!/usr/bin/env python3
"""Check Docker workspace coverage, Cargo dependencies and Rust source boundaries."""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import re
import shlex
import sys
import tomllib
from collections import ChainMap, Counter, defaultdict, deque
from functools import cache
from itertools import chain, pairwise
from pathlib import Path
from typing import NamedTuple
from urllib.parse import parse_qsl, unquote, urlsplit

try:
    from rust_lex import (
        arguments, attributes, delimiter_pairs, item_boundary, skip_test_item, test_only, tokens,
    )
except ModuleNotFoundError:  # Loaded from the repository root by unittest.
    from scripts.rust_lex import (
        arguments, attributes, delimiter_pairs, item_boundary, skip_test_item, test_only, tokens,
    )

ROOT = Path(__file__).resolve().parents[1]
# Post-extraction baseline in crates/emby-api/src/routes/ (down from 12 to 7).
MAX_API_ROUTE_COMPLEXITY_EXEMPTIONS = 7
B15_BASELINE = "scripts/b15-boundaries.json"
B15_PG19_LEDGER = "scripts/b15-pg19-tests.json"
PG19_RULE = "b15-pg19-ledger"
APP_PG19_FILTER = "tasks::pg19::"
B15_W1_PG19_MIGRATION_ORIGINS = {
    "dropped_manual_dispatch_on_full_queue_leaves_task_idle",
    "startup_recovers_interrupted_tasks_and_scheduler_claims_only_reserved_slots",
    "shutdown_settles_claims_still_in_the_event_queue",
    "server_shutdown_cancels_tasks_without_webhook_and_preserves_user_cancel_webhook",
}
B15_SERVER_PG19_ORIGINS = {
    "crates/emby-server/src/scanner_service.rs": {
        "full_scan_reconcile_aborts_when_mount_backoff_recorded_even_with_mass_delete",
        "settings_retry_recovers_strict_limits_before_enabling_deletions",
    },
    "crates/emby-server/src/tests.rs": {
        *B15_W1_PG19_MIGRATION_ORIGINS,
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
    },
}
B15_PRODUCTION_MEMBERS = {
    "emby-dto": "crates/emby-dto",
    "emby-core": "crates/emby-core",
    "emby-archive": "crates/emby-archive",
    "emby-db": "crates/emby-db",
    "emby-scanner": "crates/emby-scanner",
    "emby-media": "crates/emby-media",
    "emby-cover-render": "crates/emby-cover-render",
    "emby-metadata": "crates/emby-metadata",
    "emby-library": "crates/emby-library",
    "emby-scraping": "crates/emby-scraping",
    "emby-clouddrive": "crates/emby-clouddrive",
    "emby-playback": "crates/emby-playback",
    "emby-catalog": "crates/emby-catalog",
    "emby-app": "crates/emby-app",
    "emby-api": "crates/emby-api",
    "linlang-server": "crates/emby-server",
}
B15_ALLOWED_INTERNAL = {
    "emby-dto": set(),
    "emby-core": set(),
    "emby-archive": {"emby-core"},
    "emby-db": {"emby-core"},
    "emby-scanner": {"emby-core"},
    "emby-media": {"emby-core"},
    "emby-cover-render": set(),
    "emby-metadata": {"emby-core",},
    "emby-library": {"emby-core", "emby-db", "emby-scanner"},
    "emby-scraping": {"emby-core", "emby-db", "emby-scanner", "emby-metadata"},
    "emby-clouddrive": frozenset(),
    "emby-playback": {"emby-core", "emby-db", "emby-dto"},
    "emby-catalog": {"emby-core", "emby-db", "emby-dto"},
    "emby-app": {
        "emby-archive",
        "emby-library", "emby-scraping",
        "emby-catalog",
        "emby-clouddrive",
        "emby-playback",
        "emby-core", "emby-dto", "emby-db", "emby-media", "emby-scanner", "emby-metadata",
        "emby-cover-render",
    },
    "emby-api": {
        "emby-scraping",
        "emby-catalog",
        "emby-playback",
        "emby-app", "emby-core", "emby-dto",
    },
    "linlang-server": {
        "emby-library", "emby-scraping",
        "emby-playback",
        "emby-app", "emby-core", "emby-db", "emby-media", "emby-scanner", "emby-metadata",
        "emby-clouddrive", "emby-api",
    },
}
B15_TEST_MEMBERS = {"emby-integration-tests": "tests"}
B15_ALLOWED_TEST_INTERNAL = {
    "emby-integration-tests": {
        "emby-archive",
        "emby-playback",
        "emby-app", "emby-api", "emby-clouddrive", "emby-core", "emby-db", "emby-media",
        "emby-metadata", "emby-scraping", "linlang-server",
    },
}
B15_PACKAGES = B15_PRODUCTION_MEMBERS.keys() | B15_TEST_MEMBERS.keys()
B15_EDGES = {
    (source, target)
    for source, targets in (B15_ALLOWED_INTERNAL | B15_ALLOWED_TEST_INTERNAL).items()
    for target in targets
}
# Consumers land separately. Require a snapshot refresh when either manifest
# starts consuming the domain crate, while keeping every existing edge required.
B15_PLANNED_EDGES = {
    ("emby-app", "emby-archive"),
    ("emby-integration-tests", "emby-archive"),
}
LOWER_CRATES = (
    "emby-archive",
    "emby-catalog",
    "emby-playback",
    "emby-core", "emby-dto", "emby-db", "emby-media", "emby-scanner",
    "emby-metadata", "emby-library", "emby-scraping", "emby-clouddrive", "emby-cover-render",
)
NON_DB_LOWER_CRATES = tuple(crate for crate in LOWER_CRATES if crate != "emby-db")
DEPENDENCY_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")
SEAORM_RAW_SQL_CALLS = frozenset({
    "from_sql_and_values",
    "from_string",
    "execute_unprepared",
})
RAW_SQL_GUARD_RE = re.compile(r"//\s*arch-guard:\s*allow-raw-sql\(\s*[^)\s][^)]*\)")
INTERNAL_EMBY_DB_MODULES = frozenset({"entities", "entities_ext", "orm", "projections"})
ALLOWED_EMBY_DB_INTERNAL_REEXPORTS = frozenset({
    ("entities_ext", "covered_seaorm_table_names"),
    ("orm", "DbTransaction"),
    ("orm", "begin_tx"),
})
SAFE_SEAORM_VALUE_ALIASES = frozenset({
    "Uuid",
    "Json",
    "DateTime",
    "DateTimeUtc",
    "DateTimeWithTimeZone",
    "Decimal",
})
ARCHIVE_FORBIDDEN = (B15_PACKAGES - {"emby-core"}) | {
    "tokio", "sqlx", "sea-orm", "axum", "tower", "tower-http", "reqwest",
}
MANIFEST_RULES = {
    "emby-app": (
        "emby-app-manifest",
        {"axum", "tower", "tower-http", "emby-api", "linlang-server", "sea-orm", "sqlx"},
    ),
    "emby-api": (
        "emby-api-manifest",
        {"sqlx", "sea-orm", "flate2", "tar", "quick-xml", "linlang-server"},
    ),
    "emby-server": ("emby-server-manifest", {"sea-orm"}),
    "emby-db": ("lower-crate-dag", {"emby-app", "emby-api", "linlang-server"}),
    **{
        crate: ("lower-crate-dag", {"emby-app", "emby-api", "linlang-server", "sea-orm"})
        for crate in NON_DB_LOWER_CRATES
    },
    "emby-core": ("lower-crate-dag", {"emby-app", "emby-api", "linlang-server", "sea-orm", "axum", "redis", "sqlx", "emby-dto"}),
    "emby-archive": ("lower-crate-dag", ARCHIVE_FORBIDDEN),
    **{
        crate: ("lower-crate-dag", B15_PACKAGES | {"sea-orm"})
        for crate in ("emby-cover-render", "emby-clouddrive")
    },
}
SOURCE_RULES = {
    "emby-api": ("emby-api-no-sqlx", {"sqlx", "sea_orm"}),
    "emby-app": ("emby-app-no-http", {"axum", "tower", "tower_http", "sea_orm", "sqlx"}),
    "emby-server": ("non-db-no-sea-orm", {"sea_orm"}),
    **{crate: ("non-db-no-sea-orm", {"sea_orm"}) for crate in NON_DB_LOWER_CRATES},
    "emby-archive": ("archive-domain", {name.replace("-", "_") for name in ARCHIVE_FORBIDDEN}),
}


def dependency_line(source: str, keys: tuple[str, ...]) -> int:
    """Locate a rejected dependency by its full table path, including the target."""
    # tomllib does not retain positions. Parse just the headers and assignment
    # keys so quoted targets, dotted keys and [dependencies.foo] agree with it.
    header = ""
    for number, raw in enumerate(source.splitlines(), 1):
        line = raw.strip()
        if line.startswith("["):
            header = declaration = line
        elif "=" in line and not line.startswith("#"):
            declaration = f"{header}\n{line.partition('=')[0]} = true"
        else:
            continue
        try:
            entry = tomllib.loads(declaration)
            for key in keys:
                entry = entry[key]
        except (tomllib.TOMLDecodeError, KeyError, TypeError):
            continue
        return number
    return 1


def dependency_specs(
    manifest: dict, inherited: dict, *,
    manifest_dir: Path | None = None, workspace_root: Path | None = None,
):
    """Share Cargo table traversal and path bases between member and edge discovery."""
    scopes = [((), manifest)]
    for target, tables in manifest.get("target", {}).items():
        scopes.append((("target", target), tables))
    for prefix, scope in scopes:
        for table in DEPENDENCY_TABLES:
            for name, spec in scope.get(table, {}).items():
                base = manifest_dir
                if isinstance(spec, dict) and spec.get("workspace"):
                    spec = inherited.get(name, spec)
                    base = workspace_root
                if not isinstance(spec, dict):
                    spec = {}
                directory = base / spec["path"] if base is not None and "path" in spec else None
                yield (*prefix, table, name), spec.get("package", name), directory


def dependencies(
    manifest: dict, inherited: dict, *,
    manifest_dir: Path | None = None, workspace_root: Path | None = None,
):
    """Retain the local declaration keys even when Cargo resolves a different package."""
    for keys, package, directory in dependency_specs(
        manifest, inherited, manifest_dir=manifest_dir, workspace_root=workspace_root,
    ):
        if directory is not None and (directory / "Cargo.toml").is_file():
            data = tomllib.loads((directory / "Cargo.toml").read_text(encoding="utf-8"))
            package = data.get("package", {}).get("name", package)
        yield keys, package


def workspace_members(root: Path, patterns: list[str]):
    for pattern in patterns:
        member = Path(pattern).as_posix()
        if any(char in member for char in "*?["):
            for manifest in root.glob(f"{member}/Cargo.toml"):
                yield manifest.parent.relative_to(root).as_posix()
        else:
            yield member


def workspace_directories(root: Path, workspace: dict) -> list[str]:
    members = set(workspace_members(root, workspace.get("members", [])))
    members.difference_update(workspace_members(root, workspace.get("exclude", [])))
    return sorted(members)


def workspace_manifests(root: Path):
    """Follow in-tree path dependencies from explicit members, including inherited paths."""
    data = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    workspace = data.get("workspace", {})
    inherited = workspace.get("dependencies", {})
    base = root.resolve()
    excluded = {(root / d).resolve() for d in workspace_members(root, workspace.get("exclude", []))}
    explicit = workspace_directories(root, workspace)
    pending = deque(explicit)
    seen = {(root / d).resolve() for d in explicit}
    members = {}
    while pending:
        directory = pending.popleft()
        path = root / directory / "Cargo.toml"
        source = path.read_text(encoding="utf-8") if path.is_file() else ""
        manifest = tomllib.loads(source)
        if directory not in explicit and "workspace" in manifest:
            continue
        name = manifest.get("package", {}).get("name")
        members[directory] = name, path, source, manifest, inherited
        for _, _, target in dependency_specs(
            manifest, inherited, manifest_dir=path.parent, workspace_root=root,
        ):
            if target is None:
                continue
            target = target.resolve()
            if target in seen or target == base or not target.is_relative_to(base):
                continue
            seen.add(target)
            if any(target.is_relative_to(d) for d in excluded) or not (target / "Cargo.toml").is_file():
                continue
            pending.append(target.relative_to(base).as_posix())

    for directory in sorted(members):
        yield members[directory]


def workspace_packages(root: Path) -> dict[str, Path]:
    return {name: path.parent for name, path, *_ in workspace_manifests(root) if name}


def package_versions(root: Path, members=None) -> dict[str, str | None]:
    """Resolve explicit and workspace-inherited versions for Cargo package selectors."""
    workspace = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8")).get("workspace", {})
    inherited = workspace.get("package", {}).get("version")
    if members is None:
        members = workspace_manifests(root)
    versions = {}
    for name, _, _, manifest, _ in members:
        if not name:
            continue
        version = manifest["package"].get("version")
        if isinstance(version, dict) and version.get("workspace") is True:
            version = inherited
        versions[name] = version if isinstance(version, str) else None
    return versions


def internal_dependencies(root, members):
    packages = {name for name, *_ in members if name}
    for name, path, source, manifest, inherited in members:
        if not name:
            continue
        for keys, target in dependencies(
            manifest, inherited, manifest_dir=path.parent, workspace_root=root,
        ):
            if target in packages:
                yield (name, target), path, dependency_line(source, keys)


def workspace_edges(root: Path) -> set[tuple[str, str]]:
    return {edge for edge, _, _ in internal_dependencies(root, list(workspace_manifests(root)))}


def dependency_cycles(edges: set[tuple[str, str]]) -> list[list[str]]:
    """Enumerate simple directed cycles, visiting each only from its smallest node."""
    successors = defaultdict(list)
    for source, target in sorted(edges):
        successors[source].append(target)
    cycles = []

    def visit(node):
        for target in successors.get(node, ()):
            if target == start:
                cycles.append([*path, start])
            elif target > start and target not in path:
                path.append(target)
                visit(target)
                path.pop()

    for start in successors:
        path = [start]
        visit(start)
    return cycles


def workspace_violations(root: Path, members, declarations):
    rule = "b15-workspace-member"
    expected = B15_PRODUCTION_MEMBERS | B15_TEST_MEMBERS
    registered = set()
    for name, path, source, _, _ in members:
        directory = path.parent.relative_to(root).as_posix()
        line = dependency_line(source, ("package", "name"))
        if not name:
            yield path, line, rule, f"missing member manifest or package.name for {directory}"
        elif name not in expected:
            yield path, line, rule, f"unregistered workspace package {name} at {directory}"
        elif directory != expected[name]:
            yield path, line, rule, f"{name} must be at {expected[name]}, found {directory}"
        else:
            registered.add(name)
    for name in sorted(expected.keys() - registered):
        yield root / "Cargo.toml", 1, rule, f"missing workspace member {name} at {expected[name]}"

    allowed = B15_ALLOWED_INTERNAL | B15_ALLOWED_TEST_INTERNAL
    locations = {}
    for (source, target), path, line in declarations:
        locations.setdefault((source, target), (path, line))
        if target in allowed.get(source, ()):
            continue
        reason = ""
        if target == "linlang-server":
            reason = " (reverse dependency on the server)"
        elif target in B15_TEST_MEMBERS:
            reason = " (reverse dependency on the integration tests)"
        yield path, line, "b15-dependency", f"{source} must not depend on {target}{reason}"

    for source, target in sorted(B15_EDGES - B15_PLANNED_EDGES - locations.keys()):
        path = root / expected[source] / "Cargo.toml"
        yield path, 1, "b15-dependency", f"missing required workspace edge {source} -> {target}"

    for cycle in dependency_cycles(set(locations)):
        path, line = locations[cycle[0], cycle[1]]
        yield path, line, "b15-dependency-cycle", f"dependency cycle detected: {' -> '.join(cycle)}"


def docker_cache_inputs(path: Path):
    """Collect inputs from the stage running the first cargo build."""
    # Join Docker continuations before parsing shell redirections. A comment
    # or a quoted example of a stub must not satisfy the cache layer check.
    lines = path.read_text(encoding="utf-8").splitlines()
    source = "\n".join(line for line in lines if not line.lstrip().startswith("#"))
    copies, stubs = set(), set()
    for line in source.replace("\\\n", " ").splitlines():
        fields = line.split(maxsplit=1)
        if len(fields) != 2:
            continue
        instruction, args = fields
        if instruction.upper() == "FROM":
            copies.clear()
            stubs.clear()
        elif instruction.upper() == "COPY":
            copies.add(tuple(shlex.split(args)))
        elif instruction.upper() == "RUN":
            shell = shlex.shlex(args, posix=True, punctuation_chars=True)
            shell.whitespace_split = True
            # The final stubs and the first build can share one RUN.
            for op, target in pairwise(shell):
                if (op, target) == ("cargo", "build"):
                    return copies, stubs
                if op == ">":
                    stubs.add(target)
    return None


def dockerfile_violations(root: Path, workspace: dict):
    path = root / "docker/Dockerfile"
    rule = "dockerfile-workspace-members"
    if not path.is_file():
        if root.resolve() == ROOT.resolve():
            yield path, 1, rule, "missing Dockerfile"
        return

    inputs = docker_cache_inputs(path)
    if inputs is None:
        yield path, 1, rule, "missing cargo build for dependency cache"
        return
    copies, stubs = inputs
    members = workspace_directories(root, workspace)
    for member in members:
        manifest = (f"{member}/Cargo.toml", f"{member}/")
        if manifest not in copies:
            yield path, 1, rule, f"missing COPY {manifest[0]} {manifest[1]} before first cargo build"
        lib, main = f"{member}/src/lib.rs", f"{member}/src/main.rs"
        manifest_path = root / member / "Cargo.toml"
        data = tomllib.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {}
        if member == "tests":
            targets = ["tests/integration.rs"]
        elif (member == B15_PRODUCTION_MEMBERS["linlang-server"]
              or ("lib" in data and "bin" in data)
              or ((root / lib).is_file() and (root / main).is_file())):
            targets = [lib, main]
        elif not stubs.isdisjoint((lib, main)):
            continue
        else:
            targets = [f"{lib} or {main}"]
        for target in targets:
            if target not in stubs:
                yield path, 1, rule, f"missing placeholder for {target} before first cargo build"


def option_values(args, *flags):
    for i, arg in enumerate(args):
        key, equals, value = arg.partition("=")
        if key in flags:
            yield value if equals else (args[i + 1] if i + 1 < len(args) else "")
        elif len(arg) > 2 and arg[:2] in flags:  # Attached short option, e.g. -Fffmpeg-static.
            yield arg[2:]


def server_build_violations(path: Path, *, docker=False, selections=None):
    """Check each shell invocation independently, including both BUILD_MODE arms."""
    rule = "b15-native-build"
    source = path.read_text(encoding="utf-8")
    stage = "cache" if docker else "release"
    seen = set()
    source_build = re.compile(
        r"ffmpeg-builder|FFmpeg/archive|\bmake\s+-j|\./configure\s+--prefix=/opt/ffmpeg"
        r"|\bmake\s+-C\s+[^;&|]*ffmpeg", re.I,
    )
    command = re.compile(r"(?:^\s*(?:RUN\s+|run:\s*)?|[;&|]\s*(?:then\s+)?)cargo\s+build\b([^;&|#]*)")
    # Join shell continuations without merging separate commands in a single RUN.
    logical = ""
    for number, line in enumerate(source.splitlines(), 1):
        if line.lstrip().startswith("#"):
            continue
        if line.endswith("\\"):
            logical += line[:-1] + " "
            continue
        line, logical = logical + line, ""
        if docker and source_build.search(line):
            yield path, number, rule, "ordinary Docker builds must use the FFmpeg runtime payload"
        if docker and line.strip() in {"COPY . .", "COPY crates ./crates"}:
            stage = "final"
        for match in command.finditer(line):
            try:
                args = shlex.split(match[1])
            except ValueError as error:
                yield path, number, rule, f"cannot parse build: {error}"
                continue
            if "linlang-server" not in option_values(args, "-p", "--package"):
                continue
            release = "--release" in args
            seen.add((stage, release))
            features = frozenset(f for value in option_values(args, "-F", "--features")
                                 for f in value.replace(",", " ").split())
            switches = frozenset(args).intersection({"--all-features", "--no-default-features"})
            if selections is not None:
                selections.add((features, switches))
            if features != {"native-probe"} or switches:
                build = f"{stage} {'release' if release else 'debug'}" if docker else stage
                actual = ", ".join(sorted(features | switches)) or "none"
                yield path, number, rule, (
                    f"{build} server build requires only --features native-probe with defaults (got {actual})"
                )
    if docker:
        for layer in ("cache", "final"):
            for release in (False, True):
                if (layer, release) not in seen:
                    mode = "release" if release else "debug"
                    yield path, 1, rule, f"missing {layer} {mode} linlang-server build"
    elif not seen:
        yield path, 1, rule, "missing release linlang-server build"


NATIVE_FEATURES = {"native-probe", "ffmpeg-static"}


def native_manifest_errors(crate, source, manifest, inherited, deps):
    """Check both halves of an inherited dependency. Cargo unions their features."""
    media_names = set()
    optional_binding = False
    for keys, package in deps:
        if package not in ("ffmpeg-sys-next", "emby-media"):
            continue
        name = keys[-1]
        local = manifest
        for key in keys:
            local = local[key]
        spec = local if isinstance(local, dict) else {}
        base = inherited.get(name) if spec.get("workspace") else None
        base = base if isinstance(base, dict) else {}
        line = dependency_line(source, keys)
        if package == "ffmpeg-sys-next":
            if (crate == "emby-media" and keys == ("dependencies", "ffmpeg-sys-next")
                    and spec.get("optional") is True):
                optional_binding = True
            else:
                yield line, "ffmpeg-sys-next is only allowed as an optional emby-media dependency"
        else:
            media_names.add(name)
            if any(NATIVE_FEATURES.intersection(entry.get("features", [])) for entry in (base, spec)):
                yield line, f"{name} must not unconditionally enable native media features"

    features = manifest.get("features", {})
    if not isinstance(features, dict) or any(
        not isinstance(values, list) or not all(isinstance(v, str) for v in values)
        for values in features.values()
    ):
        yield 1, "expected a Cargo feature table of string arrays"
        return
    # Partial manifest fragments still go through the dependency checks above.
    if crate in ("emby-server", "emby-media") and ("package" in manifest or "features" in manifest):
        server = crate == "emby-server"
        if not server and not optional_binding:
            yield 1, "emby-media requires optional ffmpeg-sys-next in [dependencies]"
        if server and "emby-media" not in media_names:
            yield 1, "linlang-server requires emby-media for feature forwarding"
        required = {
            "default": {"native-probe"} if server else set(),
            "native-probe": {"emby-media/native-probe" if server else "dep:ffmpeg-sys-next"},
            "ffmpeg-static": {"native-probe", "emby-media/ffmpeg-static" if server else "ffmpeg-sys-next/static"},
        }
        for name, expected in required.items():
            actual = features.get(name)
            if (not isinstance(actual, list) or not expected.issubset(actual)
                    or (not expected and actual)):
                line = dependency_line(source, ("features", name))
                yield line, f"invalid {crate} feature {name}, requires {sorted(expected)}"

    for feature, values in features.items():
        for value in values:
            alias, _, flag = value.partition("/")
            if alias.rstrip("?") in media_names and flag in NATIVE_FEATURES:
                if crate != "emby-server" or feature != flag:
                    yield dependency_line(source, ("features", feature)), f"unexpected forwarding of {value}"


def manifest_violations(root: Path):
    workspace = root / "Cargo.toml"
    inherited = {}
    if workspace.is_file():
        data = tomllib.loads(workspace.read_text(encoding="utf-8")).get("workspace", {})
        inherited = data.get("dependencies", {})
        yield from dockerfile_violations(root, data)

    for crate, (rule, forbidden) in MANIFEST_RULES.items():
        path = root / "crates" / crate / "Cargo.toml"
        if not path.is_file():
            if crate == "emby-app":
                yield path, 1, rule, "missing application crate manifest"
            continue
        source = path.read_text(encoding="utf-8")
        try:
            manifest = tomllib.loads(source)
        except tomllib.TOMLDecodeError as error:
            yield path, 1, rule, f"invalid Cargo manifest: {error}"
            continue
        deps = list(dependencies(
            manifest, inherited, manifest_dir=path.parent, workspace_root=root,
        ))
        for line, message in native_manifest_errors(crate, source, manifest, inherited, deps):
            yield path, line, "b15-native-features", message
        for keys, package in deps:
            name = keys[-1]
            if name in forbidden or package in forbidden:
                line = dependency_line(source, keys)
                alias = f" (as {name})" if name != package else ""
                yield path, line, rule, f"{crate} must not depend on {package}{alias}"

    tests_manifest = root / "tests" / "Cargo.toml"
    if tests_manifest.is_file():
        source = tests_manifest.read_text(encoding="utf-8")
        try:
            manifest = tomllib.loads(source)
        except tomllib.TOMLDecodeError as error:
            yield tests_manifest, 1, "tests-manifest", f"invalid Cargo manifest: {error}"
        else:
            for keys, package in dependencies(
                manifest, inherited, manifest_dir=tests_manifest.parent, workspace_root=root,
            ):
                name = keys[-1]
                if name == "sea-orm" or package == "sea-orm":
                    line = dependency_line(source, keys)
                    yield tests_manifest, line, "tests-manifest", "tests must not depend on sea-orm"


def lex(source: str) -> tuple[list[str], list[int]]:
    words, lines = [], []
    for word, line, _, _ in tokens(source):
        if not word.startswith("//"):
            words.append(word)
            lines.append(line)
    return words, lines


def complexity_exemptions(attr: list[str]) -> int:
    if attr[:2] == ["cfg_attr", "("]:
        args = arguments(attr)
        if not test_only(next(args, [])):
            return sum(map(complexity_exemptions, args))
    if attr[:2] in (["allow", "("], ["expect", "("]):
        return int(["clippy", "::", "cognitive_complexity"] in arguments(attr))
    return 0


def use_roots(words: list[str], pairs: dict[int, int], i: int):
    """Find bare crate imports, including use ::name and use {name as alias, ...}."""
    if words[i:i + 1] == ["::"]:
        i += 1
    if i in pairs and words[i] == "{":
        end = pairs[i]
        i += 1
        while i < end:
            yield from use_roots(words, pairs, i)
            while i < end and words[i] != ",":
                i = pairs.get(i, i) + 1
            i += 1
    else:
        yield i


def parse_use_tree(
    words: list[str],
    lines: list[int],
    pairs: dict[int, int],
    start: int,
    end: int,
    prefix: tuple[str, ...] = (),
):
    """Yield (full_path_segments, local_binding_name, line_no) for a Rust `use` subtree."""
    if start >= end:
        return
    if not prefix and words[start:start + 1] == ["::"]:
        start += 1
    cur = start
    segs: list[str] = []
    while cur < end:
        tok = words[cur]
        if tok == "{" and cur in pairs:
            brace_end = min(pairs[cur], end)
            sub_start = cur + 1
            k = sub_start
            while k <= brace_end:
                if k == brace_end or words[k] == ",":
                    if sub_start < k:
                        yield from parse_use_tree(
                            words, lines, pairs, sub_start, k, prefix + tuple(segs)
                        )
                    sub_start = k + 1
                    k += 1
                else:
                    k = pairs.get(k, k) + 1
            return
        if tok == "*":
            yield (prefix + tuple(segs) + ("*",), "*", lines[cur])
            return
        seg_line = lines[cur]
        cur += 1
        if cur < end and words[cur] == "::":
            segs.append(tok)
            cur += 1
            continue
        alias = tok
        if cur + 1 < end and words[cur] == "as":
            alias = words[cur + 1]
        if tok == "self":
            full = prefix + tuple(segs)
            local = alias if alias != "self" else (full[-1] if full else "self")
            if full:
                yield (full, local, seg_line)
        else:
            yield (prefix + tuple(segs) + (tok,), alias, seg_line)
        return


def collect_active_bindings(
    words: list[str],
    lines: list[int],
    pairs: dict[int, int],
    *,
    skip_tests: bool,
) -> tuple[dict[str, str], list[tuple[tuple[str, ...], str, int, bool]]]:
    """Collect root crate/module aliases and normalized `use` bindings `(path, local, line, is_external_pub)`."""
    raw_bindings: list[tuple[tuple[str, ...], str, int, bool]] = []
    i = 0
    while i < len(words):
        word = words[i]
        if skip_tests and word == "#":
            attr_end, attrs = attributes(words, pairs, i)
            if any(test_only(attr) or attr[:3] == ["tokio", "::", "test"] for _, _, attr in attrs):
                i = skip_test_item(words, pairs, attr_end, attrs[0][1])
                continue
        is_ext_pub = (
            i > 0
            and words[i - 1] == "pub"
            and words[i:i + 1] != ["("]
        )
        if word == "use":
            semi = i + 1
            while semi < len(words) and words[semi] != ";":
                semi = pairs.get(semi, semi) + 1
            for full, local, line_no in parse_use_tree(words, lines, pairs, i + 1, semi):
                raw_bindings.append((full, local, line_no, is_ext_pub))
            i = semi + 1
            continue
        if word == "extern" and words[i + 1:i + 2] == ["crate"] and i + 2 < len(words):
            target = words[i + 2]
            local = words[i + 4] if words[i + 3:i + 4] == ["as"] and i + 4 < len(words) else target
            ext_pub = i > 0 and words[i - 1] == "pub"
            raw_bindings.append(((target,), local, lines[i + 2], ext_pub))
        i += 1

    direct_aliases: dict[str, str] = {}
    for full, local, _, _ in raw_bindings:
        if len(full) == 1 and local not in ("_", "*"):
            direct_aliases[local] = full[0]

    def resolve_root(name: str) -> str:
        seen = set()
        cur = name
        while cur in direct_aliases and direct_aliases[cur] != cur and cur not in seen:
            seen.add(cur)
            cur = direct_aliases[cur]
        return cur

    resolved_aliases = {local: resolve_root(target) for local, target in direct_aliases.items()}
    normalized: list[tuple[tuple[str, ...], str, int, bool]] = []
    for full, local, line_no, is_ext_pub in raw_bindings:
        if full:
            norm_full = (resolve_root(full[0]), *full[1:])
        else:
            norm_full = full
        normalized.append((norm_full, local, line_no, is_ext_pub))
    return resolved_aliases, normalized


def roots_for(target: str, resolved_aliases: dict[str, str]) -> set[str]:
    return {target} | {local for local, mapped in resolved_aliases.items() if mapped == target}


def rust_path_literal(literal: str, base: Path) -> Path | None:
    match = re.fullmatch(r'(?:r#*)?"([^"]+)"#*', literal)
    if match:
        return Path(os.path.normpath(base / match[1]))
    return None


def path_attribute(attr: list[str], base: Path) -> Path | None:
    if len(attr) == 3 and attr[:2] == ["path", "="]:
        return rust_path_literal(attr[2], base)
    return None


def requires_native(expr):
    # Unknown flags (including test and unix) can be true in a non-native build.
    if expr[:2] == ["cfg_attr", "("]:
        args = arguments(expr)
        return (cfg_eval(next(args, []), native_off=True) is True
                and any(requires_native(attr) for attr in args))
    return cfg_eval(expr, native_off=True) is False


def module_paths(attrs, directory: Path, path_base: Path, name: str, gated: bool, gate):
    """A conditional path can select a test file without gating the default file."""
    for _, _, attr in attrs:
        if path := path_attribute(attr, path_base):
            yield path, gated
            return
        if attr[:2] == ["cfg_attr", "("]:
            args = arguments(attr)
            path_gated = gate(next(args, []))
            for arg in args:
                if path := path_attribute(arg, path_base):
                    yield path, gated or path_gated
    yield directory / f"{name}.rs", gated
    yield directory / name / "mod.rs", gated


def module_declarations(
    words: list[str], pairs: dict[int, int], directory: Path, path_base: Path,
    i: int = 0, inherited: bool = False, gate=test_only,
):
    """Resolve external modules, descending into inline modules but skipping other bodies."""
    while i < len(words) and words[i] != "}":
        i, attrs = attributes(words, pairs, i)
        gated = inherited or any(gate(attr) for _, _, attr in attrs)
        if attrs and attrs[0][1]:  # Inner #![cfg(test)] gates the entire module.
            inherited = gated
            continue
        if words[i:i + 1] == ["pub"]:
            i += 1
            if words[i:i + 1] == ["("]:
                i = pairs.get(i, i) + 1
        if i + 2 >= len(words) or words[i] != "mod":
            i = pairs.get(i, i) + 1
            continue
        name, delimiter = words[i + 1:i + 3]
        if delimiter == ";":
            yield from module_paths(attrs, directory, path_base, name, gated, gate)
        elif delimiter == "{":
            child = directory / name
            yield from module_declarations(words, pairs, child, child, i + 3, gated, gate)
        i = pairs.get(i + 2, i + 2) + 1


def module_reachability(modules, *roots):
    """Track both states. A second path can reach a previously gated file."""
    ungated, gated_files = set(), set()
    pending = [(root, False) for root in roots]
    while pending:
        path, gated = pending.pop()
        reached = gated_files if gated else ungated
        if path in reached or path not in modules:
            continue
        reached.add(path)
        pending.extend((child, gated or local_gate) for child, local_gate in modules[path])
    return ungated, gated_files


def gated_modules(src: Path, modules: dict[Path, list[tuple[Path, bool]]]) -> set[Path]:
    """Unresolved files and files reachable through any ungated path stay in scope."""
    ungated, gated = module_reachability(modules, src / "lib.rs", src / "main.rs")
    return gated - ungated


def scan_source(
    words: list[str], lines: list[int], pairs: dict[int, int], crate: str
) -> tuple[list[tuple[int, str]], list[int]]:
    _, forbidden = SOURCE_RULES[crate]
    references, exemptions = [], []
    imports = set()
    i = attr_end = 0
    while i < len(words):
        word = words[i]
        if crate == "emby-api" and word == "#" and i >= attr_end:
            attr_end, attrs = attributes(words, pairs, i)
            if any(test_only(attr) or attr[:3] == ["tokio", "::", "test"] for _, _, attr in attrs):
                i = skip_test_item(words, pairs, attr_end, attrs[0][1])
                continue
            for pos, _, attr in attrs:
                exemptions.extend([lines[pos]] * complexity_exemptions(attr))
        # Visit paths inside attributes, but skip a test-only cfg_attr without
        # skipping the production item it decorates.
        if word == "cfg_attr" and i < attr_end and i + 1 in pairs:
            end = pairs[i + 1] + 1
            if test_only(next(arguments(words[i:end]), [])):
                i = end
                continue
        if word == "use":
            imports.update(use_roots(words, pairs, i + 1))
        elif word == "extern" and words[i + 1:i + 2] == ["crate"]:
            imports.add(i + 2)
        elif word in forbidden and (i in imports or words[i + 1:i + 2] == ["::"]):
            references.append((lines[i], word))
        i += 1
    return references, exemptions


DB_TASK_POLICY = {
    "BUILTIN_TASKS", "ensure_builtin_tasks", "sync_catch_up_default_trigger",
    "sync_catch_up_default_trigger_tx", "DailyTrigger", "WeeklyTrigger", "IntervalTrigger",
    "TimeOfDayTicks", "DayOfWeek", "next_run_after", "Datelike", "Timelike",
    "mpsc", "Sender", "try_send", "reserve_owned", "fs_event_tx", "TaskCommand",
}
SERVER_ENGINES = {
    "scanner_service", "workers", "task_adapters", "clouddrive_bridge", "discovery",
    "episode_catch_up", "intro_detection", "media_analysis", "media_parser", "scan_source", "metadata_queue",
    "metadata_resume", "mount_guard", "video_previews", "scheduled_tasks",
}


def db_boundary_errors(src, path, words, lines, pairs):
    for word, line in zip(words, lines):
        if word in ("AppState", "FsEvent", "FsEventKind"):
            yield path, line, "b15-db-state", f"emby-db must not reference {word}"
    if path == src / "repo/tasks.rs":
        file = active_rust(words, lines, pairs)
        for word, line in zip(file.words, file.lines):
            literal = cfg_string(word)
            if word in DB_TASK_POLICY or literal in DB_TASK_POLICY or (literal and not literal.isascii()):
                yield path, line, "b15-db-tasks", f"task policy belongs in emby-app: {word}"


def cover_host_access(words, i):
    word = words[i]
    value = cfg_string(word) or word
    if ("LINLANG_FONTS_DIR" in value or "/usr/share/fonts" in value
            or value in ("fontconfig", "fontdb", "read_dir")
            or words[i:i + 3] == ["File", "::", "open"]):
        return True
    if word in ("env", "fs"):
        # Grouped imports and renamed modules still spell the source segment.
        if i and words[i - 1] in ("::", "{", ","):
            return True
        if words[i + 1:i + 2] == ["::"]:
            return True
    if word in ("env", "option_env") and words[i + 1:i + 2] == ["!"]:
        return words[i + 3:i + 4] != ['"CARGO_MANIFEST_DIR"']
    return word in ("var", "var_os") and words[i + 1:i + 2] == ["("]


def server_library_errors(words, lines, pairs):
    for i, word in enumerate(words):
        if (word == "global_allocator" or word.lower() in ("malloc_conf", "_rjem_malloc_conf")
                or cfg_string(word) in ("malloc_conf", "_rjem_malloc_conf")):
            yield lines[i], word
        if word != "pub" or i + 2 >= len(words):
            continue
        if words[i + 1] == "mod" and words[i + 2] in SERVER_ENGINES:
            yield lines[i], words[i + 2]
        if words[i + 1] == "use":
            end = statement_end(words, pairs, i + 2)
            for full, _, line in parse_use_tree(words, lines, pairs, i + 2, end):
                if SERVER_ENGINES.intersection(full):
                    yield line, "::".join(full)


def w1_source_violations(crate, src, files, modules):
    gated = gated_modules(src, modules)
    library = set()
    if crate == "emby-server":
        direct, conditional = module_reachability(modules, src / "lib.rs")
        library = direct | conditional
    for path, file in files.items():
        if crate in ("emby-core", "emby-scanner", "emby-server"):
            for word, line in zip(file.words, file.lines):
                if word == "RunScheduledTask":
                    yield path, line, "b15-task-event", "RunScheduledTask is retired, including in tests"
        if path in library:
            for line, name in server_library_errors(*file):
                yield path, line, "b15-server-library", f"{name} belongs in the server binary"
        if crate == "emby-cover-render":
            for i, line in enumerate(file.lines):
                if cover_host_access(file.words, i):
                    yield path, line, "b15-cover-purity", f"host access via {file.words[i]}"
        if crate == "emby-app" and path not in gated and path.is_relative_to(src / "tasks"):
            active = active_rust(*file)
            for word, line in zip(active.words, active.lines):
                if word in ("fs_event_tx", "FsEvent", "FsEventKind"):
                    yield path, line, "b15-task-queue", f"tasks must not use {word}"
        if "ffmpeg_sys_next" in file.words and not (crate == "emby-media" and path in gated):
            active = active_rust(*file, exclude=requires_native)
            for word, line in zip(active.words, active.lines):
                if word == "ffmpeg_sys_next":
                    yield path, line, "b15-native-ffi", "ffmpeg_sys_next requires native-probe"


def w2_source_violations(crate, src, files):
    forbidden = {
        "emby-media": {"AppConfig", "AppState", "RuntimeConfig"},
        "emby-metadata": {"AppConfig", "AppState", "RuntimeConfig", "from_app_state"},
    }.get(crate, set())
    if crate in {"emby-catalog", "emby-playback", "emby-library", "emby-scraping", "emby-core", "emby-db", "emby-media", "emby-metadata", "emby-scanner"}:
        forbidden.update({"AppError", "AppResult", "ApiError", "ApiResult", "IntoResponse"})
    if crate == "emby-core":
        forbidden.update({"axum", "sqlx", "redis", "emby_dto", "AppState", "RuntimeConfig"})
    if crate in {"emby-catalog", "emby-playback", "emby-library", "emby-scraping"}:
        forbidden.update({"AppState", "ApiState", "RuntimeConfig", "RedisCache", "redis", "axum", "sqlx"})
    if crate == "emby-playback":
        forbidden.update({"scrobble", "ScrobbleEvent", "ScrobblePlaybackKind", "last_scrobble_report",
                          "emby_clouddrive", "CloudDriveService", "StatusCode"})
    if not forbidden:
        return
    for path, file in files.items():
        merge = crate == "emby-metadata" and (
            path == src / "merge.rs" or path.is_relative_to(src / "merge")
        )
        for word, line in zip(file.words, file.lines):
            if merge and word == "emby_scanner":
                yield path, line, "b15-merge-purity", "merge must use shared metadata field rules"
            if word in forbidden:
                yield path, line, "b15-narrow-inputs", f"{crate} must not depend on {word}"


def source_violations(root: Path, ceiling: int):
    exemptions = []
    for crate, (rule, _) in SOURCE_RULES.items():
        src = root / "crates" / crate / "src"
        findings, modules, files = {}, {}, {}
        gate = requires_native if crate == "emby-media" else test_only
        for path in sorted(src.rglob("*.rs")):
            words, lines = lex(path.read_text(encoding="utf-8"))
            pairs = delimiter_pairs(words)
            files[path] = RustFile(words, lines, pairs)
            for line in sorted(set(playstate_sql_lines(words, lines, pairs))):
                yield path, line, "b15-playstate-write", "user_item_data mutations belong to repo::playstate"
            findings[path] = scan_source(words, lines, pairs, crate)
            if crate in ("emby-api", "emby-media", "emby-app", "emby-server"):
                directory = path.parent
                if path.name != "mod.rs" and path not in (src / "lib.rs", src / "main.rs"):
                    directory = path.with_suffix("")
                modules[path] = list(module_declarations(words, pairs, directory, path.parent, gate=gate))

        yield from w1_source_violations(crate, src, files, modules)
        yield from w2_source_violations(crate, src, files)
        excluded = gated_modules(src, modules) if crate == "emby-api" else set()
        for path, (references, lines) in findings.items():
            if path in excluded:
                continue
            for line, name in references:
                yield path, line, rule, f"{crate} must not reference {name}"
            if crate == "emby-api" and path.relative_to(src).parts[0] == "routes":
                exemptions.extend((path, line) for line in lines)

    if len(exemptions) > ceiling:
        path, line = exemptions[ceiling]
        message = f"found {len(exemptions)} cognitive_complexity exemptions, maximum {ceiling}"
        yield path, line, "emby-api-route-complexity-ceiling", message

    yield from api_tx_violations(root)
    yield from app_tx_violations(root)
    yield from emby_db_violations(root)
    yield from tests_source_violations(root)


def api_tx_violations(root: Path):
    """Forbid direct pool `.begin()` and `emby_db::begin_tx` / `DbTransaction` orchestration inside emby-api."""
    src = root / "crates" / "emby-api" / "src"
    if not src.is_dir():
        return
    modules = {}
    parsed = {}
    for path in sorted(src.rglob("*.rs")):
        words, lines = lex(path.read_text(encoding="utf-8"))
        pairs = delimiter_pairs(words)
        parsed[path] = (words, lines, pairs)
        directory = path.parent
        if path.name != "mod.rs" and path not in (src / "lib.rs", src / "main.rs"):
            directory = path.with_suffix("")
        modules[path] = list(module_declarations(words, pairs, directory, path.parent))
    excluded = gated_modules(src, modules)
    tx_symbols = {"begin_tx", "DbTransaction"}
    for path, (words, lines, pairs) in parsed.items():
        if path in excluded:
            continue
        aliases, bindings = collect_active_bindings(words, lines, pairs, skip_tests=True)
        db_roots = roots_for("emby_db", aliases)
        imported_tx_locals = set()
        for full, local, line_no, _ in bindings:
            if len(full) >= 2 and full[0] == "emby_db" and (full[1] in tx_symbols or full[1] == "*"):
                sym = full[1]
                yield path, line_no, "emby-api-no-db-tx", f"emby-api must delegate {sym} transactions to emby-app"
                if local not in ("_", "*"):
                    imported_tx_locals.add(local)

        i = 0
        while i < len(words):
            word = words[i]
            if word == "#":
                attr_end, attrs = attributes(words, pairs, i)
                if any(test_only(attr) or attr[:3] == ["tokio", "::", "test"] for _, _, attr in attrs):
                    i = skip_test_item(words, pairs, attr_end, attrs[0][1])
                    continue
            if word == "use":
                while i < len(words) and words[i] != ";":
                    i = pairs.get(i, i) + 1
                i += 1
                continue
            if (
                word in db_roots
                and words[i + 1:i + 2] == ["::"]
                and words[i + 2:i + 3]
                and words[i + 2] in tx_symbols
            ):
                sym = words[i + 2]
                yield path, lines[i], "emby-api-no-db-tx", f"emby-api must delegate {sym} transactions to emby-app"
            elif word in imported_tx_locals:
                yield path, lines[i], "emby-api-no-db-tx", f"emby-api must delegate {word} transactions to emby-app"
            elif word == "begin" and i > 0 and words[i - 1] == "." and words[i + 1:i + 3] == ["(", ")"]:
                yield path, lines[i], "emby-api-no-db-tx", "emby-api must not call .begin() directly; delegate transactions to emby-app"
            i += 1


def app_tx_violations(root: Path):
    """Forbid raw sqlx pool `.begin()` inside emby-app; cross-repo transactions must use `emby_db::begin_tx`."""
    src = root / "crates" / "emby-app" / "src"
    if not src.is_dir():
        return
    for path in sorted(src.rglob("*.rs")):
        words, lines = lex(path.read_text(encoding="utf-8"))
        for i, word in enumerate(words):
            if word == "begin" and i > 0 and words[i - 1] == "." and words[i + 1:i + 3] == ["(", ")"]:
                yield (
                    path,
                    lines[i],
                    "emby-app-no-raw-pool-tx",
                    "emby-app must use emby_db::begin_tx(&pool) instead of raw pool .begin()",
                )


def strip_local_module_prefix(full: tuple[str, ...]) -> tuple[str, ...]:
    while full and full[0] in ("crate", "self", "super"):
        full = full[1:]
    return full


def module_name(src: Path, path: Path) -> tuple[str, ...]:
    parts = path.relative_to(src).with_suffix("").parts
    return parts[:-1] if parts[-1] in ("lib", "mod") else parts


def rust_path(words: list[str], start: int) -> tuple[str, ...]:
    end = start + 1
    while end + 1 < len(words) and words[end] == "::" and words[end + 1].isidentifier():
        end += 2
    return tuple(words[start:end:2])


def imported_path(module, full, aliases):
    """Resolve a path against crate-qualified imports without tainting unrelated names."""
    if not full:
        return None
    base = module
    if full[0] == "crate":
        base, full = (), full[1:]
    elif full[0] == "self":
        full = full[1:]
    while full and full[0] == "super":
        base, full = base[:-1], full[1:]
    for end in range(1, len(full) + 1):
        if target := aliases.get(base + full[:end]):
            return target + full[end:]
    return None


def sqlx_path(module, full, aliases):
    stripped = strip_local_module_prefix(full)
    if stripped[:1] == ("sqlx",):
        return stripped
    return imported_path(module, full, aliases)


def sqlx_reference(words, pos, module, aliases, start):
    # Only resolve complete paths, e.g. std::io::Error must never match an
    # imported Error just because the last identifier is the same.
    if not words[pos].isidentifier():
        return None
    if pos >= start + 2 and words[pos - 1] == "::" and words[pos - 2].isidentifier():
        return None
    full = rust_path(words, pos)
    resolved = sqlx_path(module, full, aliases)
    if not resolved and full[0] in ("crate", "self", "super"):
        # An inline module can qualify an import from the same file.
        resolved = aliases.get(module + (full[-1],))
    return resolved


def db_aliases(src, files, resolve, *, excluded=()):
    """Index imports and type aliases before checking signatures, independent of file order."""
    candidates = []
    for path, (words, _, _, _, bindings) in files.items():
        module = module_name(src, path)
        for full, local, _, _ in bindings:
            if local not in ("_", "*"):
                candidates.append((module, local, full))
        for i, word in enumerate(words):
            if word == "type" and words[i + 2:i + 3] == ["="]:
                candidates.append((module, words[i + 1], rust_path(words, i + 3)))
    aliases = {}
    while True:
        before = len(aliases)
        for module, local, full in candidates:
            resolved = resolve(module, full, aliases)
            if resolved and resolved not in excluded:
                aliases.setdefault(module + (local,), resolved)
        if len(aliases) == before:
            return aliases


def type_boundary(words, pairs, start, stops):
    """Find a delimiter outside nested Rust types, including generic arguments."""
    depth = 0
    i = start
    while i < len(words):
        if not depth and words[i] in stops:
            break
        if words[i] == "<":
            depth += 1
        elif words[i] == ">" and words[i - 1] != "-" and depth:
            depth -= 1
        i = pairs.get(i, i) + 1
    return i


def field_ranges(words, pairs, opening):
    """Split fields or variants, skipping attributes and test-only entries."""
    i = opening + 1
    while i < pairs[opening]:
        start, attrs = attributes(words, pairs, i)
        end = type_boundary(words, pairs, start, (",", ")", "}"))
        if start < end and not any(test_only(attr) for _, _, attr in attrs):
            yield start, end
        i = end + 1


def public_payload_types(words, pairs, kind, start):
    """Tuple fields carry visibility. Enum payloads inherit it from the enum."""
    if kind == "struct":
        body = type_boundary(words, pairs, start, ("(", "{", ";", "where"))
        if body not in pairs or words[body] != "(":
            return
        for field, end in field_ranges(words, pairs, body):
            if words[field] != "pub":
                continue
            if field + 1 in pairs and words[field + 1] == "(":
                # Distinguish pub(crate) from a public tuple like pub (crate::T, U).
                inner = words[field + 2:pairs[field + 1]]
                if inner[:1] == ["in"] or inner in (["crate"], ["super"], ["self"]):
                    continue
            yield field + 1, end
        return

    body = item_boundary(words, pairs, start)
    if body not in pairs:
        return
    for variant, _ in field_ranges(words, pairs, body):
        payload = variant + 1
        if payload in pairs and words[payload] in ("(", "{"):
            for field, end in field_ranges(words, pairs, payload):
                yield field + (2 if words[payload] == "{" else 0), end


# Limit mutations to the five transaction entry modules. Reads (including
# FOR UPDATE), ownership locks and foreign-key cascades remain independent.
PLAYSTATE_WRITERS = {"local", "import", "remote", "copy", "rekey"}
PLAYSTATE_DML = re.compile(
    r'\b(?:insert\s+into|merge\s+into|update|delete\s+from|truncate(?:\s+table)?)'
    r'\s+(?:only\s+)?(?:\w+\s*\.\s*)?user_item_data\b', re.I,
)
ENTITY_MUTATIONS = {
    "insert", "insert_many", "insert_active_model", "update", "update_many",
    "delete", "delete_by_id", "delete_many", "save",
}


def playstate_sql_lines(words, lines, pairs):
    for i, word in enumerate(words):
        if word == "concat" and words[i + 1:i + 3] == ["!", "("] and i + 2 in pairs:
            sql = "".join(cfg_string(s) or "" for s in words[i + 3:pairs[i + 2]])
        elif "user_item_data" in word.lower():
            sql = cfg_string(word)
        else:
            continue
        if sql:
            sql = re.sub(r"/\*.*?\*/|--[^\n]*", " ", sql, flags=re.S)
            if PLAYSTATE_DML.search(sql.replace('"', "")):
                yield lines[i]


def playstate_path(module, full, aliases):
    if "user_item_data" in full:
        return full[full.index("user_item_data"):]
    if "UserItemData" in full:
        return ("user_item_data", "Entity", *full[full.index("UserItemData") + 1:])
    return imported_path(module, full, aliases)


def playstate_write_violations(path, module, words, lines, pairs, bindings, aliases):
    violations = set(playstate_sql_lines(words, lines, pairs))
    glob = any(local == "*" and playstate_path(module, full, aliases) == ("user_item_data", "*")
               for full, local, _, _ in bindings)

    def resolve(i):
        full = rust_path(words, i)
        if glob and full[0] in ("Entity", "ActiveModel"):
            return ("user_item_data", *full)
        return playstate_path(module, full, aliases)

    for i, word in enumerate(words):
        if not word.isidentifier() or (i >= 2 and words[i - 1] == "::" and words[i - 2].isidentifier()):
            continue
        if word in ("into_table", "from_table", "table") and i + 1 in pairs:
            for pos in range(i + 2, pairs[i + 1]):
                if (cfg_string(words[pos]) == "user_item_data"
                        or (words[pos].isidentifier() and resolve(pos) == ("user_item_data", "Entity"))):
                    violations.add(lines[i])
                    break
        if words[i + 1:i + 2] not in (["::"], ["{"]):
            continue
        target = resolve(i)
        if not target or len(target) < 2:
            continue
        if target[1] == "Entity" and len(target) > 2 and target[2] in ENTITY_MUTATIONS:
            violations.add(lines[i])
        if target[1] == "ActiveModel":
            end = i + len(rust_path(words, i)) * 2 - 1
            if len(target) > 2 or words[end:end + 1] == ["{"]:
                violations.add(lines[i])

    for line in sorted(violations):
        yield path, line, "b15-playstate-write", "user_item_data mutations belong to repo::playstate"


def emby_db_violations(root: Path):
    src = root / "crates" / "emby-db" / "src"
    files = {}
    for path in sorted(src.rglob("*.rs")):
        words, lines, guards = [], [], set()
        for word, line, _, _ in tokens(path.read_text(encoding="utf-8")):
            if word.startswith("//"):
                if RAW_SQL_GUARD_RE.match(word):
                    guards.add(line)
            else:
                words.append(word)
                lines.append(line)
        pairs = delimiter_pairs(words)
        aliases, bindings = collect_active_bindings(words, lines, pairs, skip_tests=False)
        files[path] = words, lines, pairs, aliases, bindings
        yield from raw_sql_violations(path, words, lines, guards)
        yield from db_boundary_errors(src, path, words, lines, pairs)
        yield from w2_source_violations("emby-db", src, {path: RustFile(words, lines, pairs)})

    # PgPool is an allowed type. Its methods import no other SQLx symbols.
    sqlx = db_aliases(src, files, sqlx_path, excluded={("sqlx", "PgPool")})
    playstate = db_aliases(src, files, playstate_path)
    for path, (words, lines, pairs, aliases, bindings) in files.items():
        module = module_name(src, path)
        if not (len(module) == 3 and module[:2] == ("repo", "playstate") and module[2] in PLAYSTATE_WRITERS):
            yield from playstate_write_violations(path, module, words, lines, pairs, bindings, playstate)
        if module and module[0] in ("models", "repo", "projections"):
            yield from migrated_repo_violations(path, module, words, lines, pairs, bindings, sqlx)
        if module and module[0] in ("entities", "entities_ext", "projections"):
            continue
        sea_roots = roots_for("sea_orm", aliases)
        from_row = {"FromRow"}
        projections = {"FromQueryResult", "DerivePartialModel"}
        forbidden_type_locals = set()
        for full, local, line_no, is_ext_pub in bindings:
            stripped = strip_local_module_prefix(full)
            if not stripped:
                continue
            head = stripped[0]
            resolved = sqlx_path(module, full, sqlx)
            if resolved and resolved != ("sqlx", "PgPool"):
                if resolved[-1] == "FromRow":
                    from_row.add(local)
                if is_ext_pub:
                    yield (
                        path, line_no, "emby-db-no-public-sqlx",
                        f"emby-db must not publicly re-export {'::'.join(resolved)}",
                    )
            if head in sea_roots and stripped[-1] in projections:
                projections.add(local)
            if head in sea_roots and local not in SAFE_SEAORM_VALUE_ALIASES and local not in ("_", "*"):
                forbidden_type_locals.add(local)
            if head in INTERNAL_EMBY_DB_MODULES and stripped not in ALLOWED_EMBY_DB_INTERNAL_REEXPORTS:
                if local not in ("_", "*"):
                    forbidden_type_locals.add(local)
            if is_ext_pub:
                if head in sea_roots:
                    yield (
                        path,
                        line_no,
                        "emby-db-no-public-sea-orm",
                        "emby-db must not publicly re-export sea_orm symbols",
                    )
                elif head in INTERNAL_EMBY_DB_MODULES and stripped not in ALLOWED_EMBY_DB_INTERNAL_REEXPORTS:
                    joined = "::".join(stripped)
                    yield (
                        path,
                        line_no,
                        "emby-db-no-public-sea-orm",
                        f"emby-db must not publicly re-export internal ORM item {joined}",
                    )

        forbidden_types = sea_roots | INTERNAL_EMBY_DB_MODULES | forbidden_type_locals

        def public_type_violations(start, end, context):
            for pos in range(start, end):
                resolved = sqlx_reference(words, pos, module, sqlx, start)
                if resolved and resolved != ("sqlx", "PgPool"):
                    yield (
                        path, lines[pos], "emby-db-no-public-sqlx",
                        f"emby-db public {context} must not expose SQLx types other than PgPool",
                    )
                    return
                if words[pos] in forbidden_types:
                    yield (
                        path, lines[pos], "emby-db-no-public-sea-orm",
                        f"emby-db public {context} must not expose `{words[pos]}`",
                    )
                    return

        i = 0
        while i < len(words):
            word = words[i]
            if word == "#":
                attr_end, attrs = attributes(words, pairs, i)
                if any(test_only(attr) or attr[:3] == ["tokio", "::", "test"] for _, _, attr in attrs):
                    i = skip_test_item(words, pairs, attr_end, attrs[0][1])
                    continue
                if words[attr_end:attr_end + 2] == ["pub", "struct"] and module[:1] != ("orm",):
                    for pos, _, attr in attrs:
                        if "derive" not in attr:
                            continue
                        if from_row.intersection(attr):
                            yield (
                                path, lines[pos], "emby-db-no-public-sqlx",
                                "public structs must not derive FromRow",
                            )
                        if projections.intersection(attr):
                            yield (
                                path, lines[pos], "emby-db-no-public-sea-orm",
                                "public structs must not derive FromQueryResult or DerivePartialModel",
                            )
                if attrs:
                    i = attr_end
                    continue
            if word == "pub" and words[i + 1:i + 2] != ["("]:
                k = i + 1
                if words[k:k + 1] == ["async"]:
                    k += 1
                kw = words[k] if k < len(words) else ""
                if kw == "mod" and k + 1 < len(words) and words[k + 1] in INTERNAL_EMBY_DB_MODULES:
                    yield (
                        path,
                        lines[k + 1],
                        "emby-db-no-public-sea-orm",
                        f"emby-db module `{words[k + 1]}` must stay pub(crate)",
                    )
                elif words[k + 1:k + 2] == [":"]:
                    end = type_boundary(words, pairs, k + 2, (",", "}"))
                    yield from public_type_violations(k + 2, end, "field")
                elif kw in ("struct", "enum"):
                    for start, end in public_payload_types(words, pairs, kw, k + 2):
                        yield from public_type_violations(start, end, f"{kw} field")
                elif kw in ("fn", "type", "const", "static", "trait"):
                    end = item_boundary(words, pairs, k + 1)
                    yield from public_type_violations(k + 1, end, f"{kw} signature")
                    i = pairs.get(end, end) + 1
                    continue
            i += 1


def tests_source_violations(root: Path):
    """Forbid sea_orm imports/usages in workspace integration tests."""
    tests_dir = root / "tests"
    if not tests_dir.is_dir():
        return
    for path in sorted(tests_dir.rglob("*.rs")):
        words, lines = lex(path.read_text(encoding="utf-8"))
        pairs = delimiter_pairs(words)
        imports = set()
        for i, word in enumerate(words):
            if word == "use":
                imports.update(use_roots(words, pairs, i + 1))
            elif word == "extern" and words[i + 1:i + 2] == ["crate"]:
                imports.add(i + 2)
            elif word == "sea_orm" and (i in imports or words[i + 1:i + 2] == ["::"]):
                yield path, lines[i], "tests-no-sea-orm", "tests must not reference sea_orm"


def migrated_repo_violations(path, module, words, lines, pairs, bindings, sqlx):
    """Only the shared SQLx PgPool may appear in repositories, projections and models."""
    violations = {}
    for full, _, line, _ in bindings:
        resolved = sqlx_path(module, full, sqlx)
        if resolved and resolved != ("sqlx", "PgPool"):
            violations[line] = f"must not import {'::'.join(resolved)}"

    i = 0
    while i < len(words):
        word = words[i]
        if word == "use":
            while i < len(words) and words[i] != ";":
                i = pairs.get(i, i) + 1
        elif word == "derive" and words[i + 1:i + 2] == ["("] and i + 1 in pairs:
            end = pairs[i + 1] + 1
            if any(arg[-1] == "FromRow" for arg in arguments(words[i:end])):
                violations[lines[i]] = "must not derive FromRow"
        elif word == "trusted_sql" and words[i + 1:i + 2] == ["!"]:
            violations[lines[i]] = "must not use trusted_sql!"
        elif word.isidentifier() and words[i + 1:i + 2] == ["::"]:
            resolved = sqlx_path(module, rust_path(words, i), sqlx)
            if resolved and resolved != ("sqlx", "PgPool"):
                violations[lines[i]] = f"must not use {'::'.join(resolved)}"
        i += 1
    for line, message in sorted(violations.items()):
        yield path, line, "migrated-repo-no-sqlx", f"{path.name} {message}"


def raw_sql_violations(path, words, lines, guards):
    """Each raw call needs its own nearby line comment, never a string literal."""
    prev_call_line = 0
    for i, word in enumerate(words):
        if not (
            word in SEAORM_RAW_SQL_CALLS and i > 0 and words[i - 1] in ("::", ".")
            and words[i + 1:i + 2] == ["("]
        ):
            continue
        line = lines[i]
        lower_bound = max(1, line - 5, prev_call_line)
        for candidate in range(line, lower_bound - 1, -1):
            if candidate in guards:
                guards.remove(candidate)
                break
        else:
            yield (
                path, line, "repo-raw-sql-guard",
                f"{word}() requires its own adjacent '// arch-guard: allow-raw-sql(<non-empty reason>)' comment",
            )
        prev_call_line = line


# B-15 uses lexical evidence only. Keep positions for diagnostics, never for matching.
STATE_SOURCES = {
    "AppState": "crates/emby-app/src/runtime/mod.rs",
    "ApiState": "crates/emby-api/src/state/mod.rs",
}
Location = tuple[Path, int]
Occurrences = dict[str, list[Location]]


class RustFile(NamedTuple):
    words: list[str]
    lines: list[int]
    pairs: dict[int, int]


def test_item(attr):
    return test_only(attr) or attr[:3] == ["tokio", "::", "test"]


def active_rust(words, lines, pairs, *, exclude=test_item) -> RustFile:
    """Remove attributes and excluded items while preserving original source lines."""
    active, numbers = [], []
    i = 0
    while i < len(words):
        if words[i] == "#":
            end, attrs = attributes(words, pairs, i)
            if attrs:
                if any(exclude(a) for _, _, a in attrs):
                    end = skip_test_item(words, pairs, end, attrs[0][1])
                i = end
                continue
        active.append(words[i])
        numbers.append(lines[i])
        i += 1
    return RustFile(active, numbers, delimiter_pairs(active))


def production_sources(src: Path) -> dict[Path, RustFile]:
    files, modules = {}, {}
    for path in sorted(src.rglob("*.rs")):
        words, lines = lex(path.read_text(encoding="utf-8"))
        pairs = delimiter_pairs(words)
        directory = path.parent
        if path.name != "mod.rs" and path not in (src / "lib.rs", src / "main.rs"):
            directory = path.with_suffix("")
        modules[path] = list(module_declarations(words, pairs, directory, path.parent))
        files[path] = RustFile(words, lines, pairs)
    excluded = gated_modules(src, modules)
    return {path: active_rust(*file) for path, file in files.items() if path not in excluded}


TYPE_ITEMS = {"mod", "trait", "type", "union", "struct", "enum"}
VALUE_ITEMS = {"fn", "const", "static", "struct", "enum"}
ITEM_DECLARATIONS = TYPE_ITEMS | VALUE_ITEMS
SCOPE_TOKENS = ITEM_DECLARATIONS | {"{", "}", "use", "pub", "async", "unsafe", "extern"}
MAX_IMPORT_ROUNDS = 64


class RustAlias(NamedTuple):
    scope: RustScope
    path: tuple[str, ...]
    public: bool
    declared: bool = False
    restricted_to: tuple[str, ...] = ()
    glob_source: dict[str, RustAlias] | None = None
    fallback: bool = False

    def visible_in(self, module, seen=frozenset()):
        """Check every link of a glob re-export, including cycles and withdrawn names."""
        boundary = self.restricted_to if self.public else self.scope.module
        if boundary != module[:len(boundary)]:
            return False
        if self.glob_source is None:
            return True
        if self.scope.slot in seen:
            return False
        source = self.glob_source.get(self.path[-1])
        return source is not None and source.visible_in(module, seen | {self.scope.slot})

    def import_target(self, value, previous):
        """A re-export cannot depend on the binding it would replace."""
        seen = {(id(previous), value)} if previous and previous is not self else frozenset()
        return self.target(value=value, strict=True, seen=seen)

    def imported(self, value, previous):
        """Keep the lower priority of unknown router APIs through re-exports."""
        path = self.import_target(value, previous)
        if not path:
            return None
        module, name = path[:-1], path[-1]
        if self.scope.foreign_router(module):
            modules = self.scope.modules_value if value else self.scope.modules_type
            source = modules.get(module, {}).get(name)
            if source is None or source.fallback:
                return self._replace(fallback=True)
        return self

    def target(self, *, types=False, value=False, strict=False, seen=frozenset()):
        """During import resolution, wait for local targets to provide a namespace."""
        if self.declared:
            return self.path
        key = (id(self), value)
        if key in seen:
            return ()
        seen = seen | {key}
        if self.glob_source is not None:
            # An explicit re-export may supersede the source's own glob later.
            alias = self.glob_source.get(self.path[-1])
            if alias is None or not alias.visible_in(self.scope.module):
                return ()
            return alias.target(types=types, value=value, strict=strict, seen=seen)
        path = self.scope.resolve(self.path, types=types, value=value, strict=strict, seen=seen)
        if not path:
            return ()
        # Route resolution stops at a router's public API. Check the final name
        # there too, leaving foreign and otherwise unknown symbols available.
        module, name = path[:-1], path[-1]
        in_types = name in self.scope.modules_type.get(module, {})
        in_values = name in self.scope.modules_value.get(module, {})
        if (in_types or in_values) and not (in_values if value else in_types):
            return ()
        if (strict and not in_types and not in_values and module in self.scope.modules_type
                and (types or not self.scope.foreign_router(module))):
            return ()
        return path


class RustTypeBindings(dict[str, RustAlias]):
    """Track possible module prefixes separately from resolved type bindings."""
    __slots__ = ("imported_names", "slot")

    def __init__(self):
        super().__init__()
        self.imported_names: set[str] = set()
        self.slot: int | None = None


class RustScope(NamedTuple):
    module: tuple[str, ...]
    type_bindings: ChainMap[str, RustAlias]
    value_bindings: ChainMap[str, RustAlias]
    modules_type: dict[tuple[str, ...], RustTypeBindings]
    modules_value: dict[tuple[str, ...], dict[str, RustAlias]]

    @property
    def slot(self):
        """Scopes sharing a module table share one position in the import snapshot."""
        return self.type_bindings.maps[0].slot

    def foreign_router(self, module):
        return module[:1] == ("routes",) and len(module) >= 2 and module[:2] != self.module[:2]

    def resolve(
        self, full: tuple[str, ...], *, types=False, value=False, strict=False, seen=frozenset(),
    ) -> tuple[str, ...]:
        """Only the last segment can name a value. State types follow re-exports across routers."""
        base = self.module
        lexical = full[0] not in ("crate", "self", "super")
        if not lexical:
            if full[0] == "crate":
                base, full = (), full[1:]
            elif full[0] == "self":
                full = full[1:]
            while full and full[0] == "super":
                base, full = base[:-1], full[1:]

        for i, name in enumerate(full):
            if not types and self.foreign_router(base):
                return base + full[i:]
            as_value = value and i == len(full) - 1
            local = lexical and i == 0
            if local:
                names, other = self.type_bindings, self.value_bindings
            else:
                names, other = self.modules_type.get(base, {}), self.modules_value.get(base, {})
            if as_value:
                names, other = other, names
            candidates = names.maps if local else (names,)
            if name not in names:
                if name in other:
                    return ()
                # A forward module alias can look like an external crate until
                # its own use has resolved. Wait before choosing a namespace.
                if strict and i + 1 < len(full) and (local or base in self.modules_type):
                    if any(name in bindings.imported_names for bindings in candidates):
                        return ()
                if local and (*base, name) not in self.modules_type:
                    return ("::", *full)
                base = (*base, name)
                continue

            # A use of a function can share a name with an outer module, and vice versa.
            for bindings in candidates:
                if name in bindings:
                    target = bindings[name].target(types=types, value=as_value, strict=strict, seen=seen)
                    if target:
                        base = target
                        break
            else:
                # In use foo::foo the import cannot supply its own crate prefix.
                if local and len(full) > 1 and names[name].path == full:
                    return ("::", *full)
                return ()  # All candidates were cyclic or belonged to the other namespace.
        return base

    def route_path(self, full, *, prefer_value=False):
        """Qualified calls prefer values. Imports and other paths prefer types."""
        if prefer_value:
            return self.resolve(full, value=True) or self.resolve(full)
        return self.resolve(full) or self.resolve(full, value=True)


def after_visibility(words, pairs, i):
    """Skip pub and its optional restriction, including paths in pub(in ...)."""
    if words[i] != "pub":
        return i
    i += 1
    return pairs[i] + 1 if i in pairs and words[i] == "(" else i


def declaration_keyword(words, i):
    """Keep the visibility of qualified declarations such as pub(crate) async fn."""
    j = i
    while j < len(words) and words[j] in ("async", "const", "unsafe", "extern"):
        j += 1
        if words[j - 1] == "extern" and j < len(words) and words[j].startswith('"'):
            j += 1
    return j if j < len(words) and words[j] in ("fn", "trait") else i


def file_scopes(module, file, modules_type, modules_value, imports, globs):
    """Index hoisted items by opening brace. Inline modules start a new namespace."""
    def module_scope(path):
        # Index even empty modules so pending local imports are distinguishable
        # from external symbols during namespace resolution.
        return RustScope(
            path, ChainMap(modules_type[path]), ChainMap(modules_value[path]),
            modules_type, modules_value,
        )

    words, lines, pairs = file
    scope = module_scope(module)
    blocks = {-1: scope}
    stack = []
    i = 0
    while i < len(words):
        if words[i] not in SCOPE_TOKENS:
            i += 1
            continue
        start = i
        i = after_visibility(words, pairs, i)
        if i == len(words):
            break
        public = i != start
        restriction = ()
        if i > start + 1:  # pub(crate), pub(super), pub(in crate::routes::...)
            pos = start + 2
            if words[pos] == "in":
                pos += 1
            restriction = scope.resolve(rust_path(words, pos), types=True)
        i = declaration_keyword(words, i)
        word = words[i]
        if word == "use":
            end = statement_end(words, pairs, i + 1)
            for full, local, _ in parse_use_tree(words, lines, pairs, i + 1, end):
                alias = RustAlias(scope, full, public, restricted_to=restriction)
                if local == "*" and len(full) > 1:
                    globs.append(alias)
                elif local not in ("_", "*"):
                    imports.append((local, alias))
                    if full[0] != local:  # use foo::foo can name an external crate.
                        scope.type_bindings.maps[0].imported_names.add(local)
            i = end + 1
            continue
        if word == "{":
            stack.append(scope)
            if i >= 2 and words[i - 2] == "mod":
                scope = module_scope((*scope.module, words[i - 1]))
            else:
                scope = scope._replace(
                    type_bindings=scope.type_bindings.new_child(RustTypeBindings()),
                    value_bindings=scope.value_bindings.new_child(),
                )
            blocks[i] = scope
        elif word == "}" and stack:
            scope = stack.pop()
        elif word in ITEM_DECLARATIONS and i + 1 < len(words) and words[i + 1].isidentifier():
            if word == "static" and words[i + 1] == "mut" and i + 2 < len(words):
                i += 1
            name = words[i + 1]
            # Only module-level items enter the module's glob exports.
            # Impl methods and nested items stay in their block.
            alias = RustAlias(
                scope, (*scope.module, name), public, declared=True, restricted_to=restriction,
            )
            if word == "type":
                eq = type_boundary(words, pairs, i + 2, ("=", ";", "}"))
                if words[eq:eq + 1] == ["="]:
                    target = receiver_path(words[eq + 1:statement_end(words, pairs, eq + 1)])
                    if target:
                        alias = RustAlias(scope, target, public, restricted_to=restriction)
            if word in TYPE_ITEMS:
                scope.type_bindings[name] = alias
            if word in VALUE_ITEMS:
                scope.value_bindings[name] = alias
        i += 1
    return blocks


def binding_state(bindings):
    """Scope and namespace are positional. A glob's path identifies its source table."""
    return tuple(
        frozenset(
            (name, alias.path, alias.public, alias.declared, alias.restricted_to,
             alias.glob_source is not None, alias.fallback)
            for name, alias in namespace.items()
        )
        for pair in bindings for namespace in pair
    )


def expand_glob(glob, active, pending):
    """Read the previous source table and fill only visible, unclaimed names."""
    scope = glob.scope
    target = scope.resolve(glob.path[:-1])
    seen = {scope.slot}
    for value, tables in enumerate((scope.modules_type, scope.modules_value)):
        local = pending[value]
        source = tables.get(target, {})
        for name, alias in source.items():
            if name in local or not alias.visible_in(scope.module, seen):
                continue
            previous = active[value].get(name)
            if (previous and previous.glob_source is not source
                    and not alias.import_target(value, previous)):
                continue
            local[name] = RustAlias(
                scope, (*target, name), glob.public, restricted_to=glob.restricted_to,
                glob_source=source, fallback=alias.fallback,
            )


def crate_scopes(src, files):
    """Rebuild imports from declarations until both namespaces stabilize."""
    modules_type, modules_value = defaultdict(RustTypeBindings), defaultdict(dict)
    imports, globs = [], []
    scopes = {}
    for path, file in files.items():
        module = () if path == src / "main.rs" else module_name(src, path)
        scopes[path] = file_scopes(module, file, modules_type, modules_value, imports, globs)

    # Only scopes with imports can change. Keep their original maps alive for
    # nested ChainMaps and glob_source references, publishing one whole round at a time.
    active = []
    for alias in chain((alias for _, alias in imports), globs):
        scope = alias.scope
        if scope.slot is None:
            types = scope.type_bindings.maps[0]
            types.slot = len(active)
            active.append((types, scope.value_bindings.maps[0]))

    base = [(types.copy(), values.copy()) for types, values in active]
    state = binding_state(base)
    # Settle local namespaces first. Only unresolved foreign APIs need a second phase.
    for allow_foreign in (False, True):
        seen_states = set()
        for _ in range(MAX_IMPORT_ROUNDS):
            deferred = False
            pending = [(types.copy(), values.copy()) for types, values in base]
            for name, alias in imports:
                slot = alias.scope.slot
                for value, local in enumerate(pending[slot]):
                    if name in local and not local[name].fallback:
                        continue
                    candidate = alias.imported(value, active[slot][value].get(name))
                    if not candidate:
                        continue
                    if candidate.fallback and not allow_foreign:
                        deferred = True
                    elif name not in local or not candidate.fallback:
                        local[name] = candidate

            for glob in globs:
                slot = glob.scope.slot
                expand_glob(glob, active[slot], pending[slot])

            next_state = binding_state(pending)
            if next_state == state or next_state in seen_states:
                break
            seen_states.add(state)
            state = next_state
            for pair, next_pair in zip(active, pending):
                for current, updated in zip(pair, next_pair):
                    current.clear()
                    current.update(updated)
        if not deferred:
            break
    return scopes


def struct_fields(file: RustFile):
    """Yield named structs and field positions, independent of field visibility."""
    words, _, pairs = file
    for i, word in enumerate(words):
        if word != "struct" or i + 1 >= len(words):
            continue
        body = type_boundary(words, pairs, i + 2, ("(", "{", ";"))
        if body not in pairs or words[body] != "{":
            continue
        fields = {}
        for start, end in field_ranges(words, pairs, body):
            colon = type_boundary(words, pairs, start, (":", ",", "}"))
            if start < colon < end:
                fields[words[colon - 1]] = (colon - 1, words[colon + 1:end])
        yield words[i + 1], body, fields


def state_declarations(root: Path) -> dict[str, dict[str, Location]]:
    result = {}
    for name, relative in STATE_SOURCES.items():
        path = root / relative
        if not path.is_file():
            continue
        words, lines = lex(path.read_text(encoding="utf-8"))
        file = active_rust(words, lines, delimiter_pairs(words))
        for struct, _, fields in struct_fields(file):
            if struct == name:
                result[name] = {key: (path, file.lines[pos]) for key, (pos, _) in fields.items()}
    return result


def receiver_path(tokens):
    """Peel references, lifetimes, paths and transparent wrappers."""
    i = 0
    while i < len(tokens):
        if tokens[i] in ("&", "mut", "::"):
            i += 1
        elif tokens[i] == "'":
            i += 2
        elif tokens[i].isidentifier():
            path = rust_path(tokens, i)
            i += len(path) * 2 - 1
            if path[-1] not in ("Arc", "Box", "State") or tokens[i:i + 1] != ["<"]:
                return path
            i += 1
        else:
            break
    return ()


def receiver_type(scope, path, owner=None):
    if not path:
        return None
    resolved = scope.resolve(path, types=True)
    if not resolved:
        return None
    return owner if resolved[-1] == "Self" else resolved[-1]


def state_containers(files, scopes):
    """Follow crate-local field chains such as PostScan.scan -> LibraryScan.state."""
    containers = defaultdict(dict)
    for path, file in files.items():
        for struct, body, fields in struct_fields(file):
            for name, (_, tokens) in fields.items():
                kind = receiver_type(scopes[path][body], receiver_path(tokens), struct)
                if kind:
                    containers[struct][name] = kind
    return containers


def impl_type(words, pairs, start, scope):
    # impl<'a> Trait<T> for Context<'a> where ...
    if words[start:start + 1] == ["<"]:
        start = type_boundary(words, pairs, start + 1, (">",)) + 1
    stop = type_boundary(words, pairs, start, ("for", "where", "{", ";"))
    if words[stop:stop + 1] == ["for"]:
        start = stop + 1
    return receiver_type(scope, receiver_path(words[start:item_boundary(words, pairs, start)]))


def function_signature(words, pairs, i):
    """Find a named function's parameter list and body, skipping fn pointers and declarations."""
    if i + 1 >= len(words) or not words[i + 1].isidentifier():
        return None
    args = type_boundary(words, pairs, i + 2, ("(", ";", "{"))
    if args in pairs and words[args] == "(":
        body = item_boundary(words, pairs, pairs[args] + 1)
        if body in pairs:
            return args, body
    return None


def parameter_ranges(words, pairs, opening):
    for start, end in field_ranges(words, pairs, opening):
        colon = type_boundary(words, pairs, start, (":", ",", ")"))
        yield start, min(colon, end), end


def function_parameters(file, opening, owner, scope):
    words, _, pairs = file
    bindings = {}
    for start, colon, end in parameter_ranges(words, pairs, opening):
        pattern = words[start:colon]
        if "self" in pattern:
            bindings["self"] = owner
        elif pattern and colon < end:
            # State(value): State<ApiState> binds value inside the handler.
            name = pattern[-2] if pattern[-1] == ")" and len(pattern) >= 3 else pattern[-1]
            bindings[name] = receiver_type(scope, receiver_path(words[colon + 1:end]), owner)
    return bindings


def field_type(kind, field, containers):
    if kind == "ApiState" and field == "inner":
        return "AppState"
    return containers.get(kind, {}).get(field)


def initializer_type(words, pairs, start, bindings, containers, owner, scope):
    """Infer simple constructors and borrows/clones of already typed receivers."""
    i = start
    while i < len(words) and words[i] in ("&", "mut", "*"):
        i += 1
    if i >= len(words) or not words[i].isidentifier():
        return None
    path = rust_path(words, i)
    i += 2 * len(path) - 1
    if path[-1] in ("new", "clone") and len(path) > 1 and i in pairs:
        kind = receiver_type(scope, path[:-1], owner)
        if kind in ("Arc", "Box"):
            kind = initializer_type(words, pairs, i + 1, bindings, containers, owner, scope)
        i = pairs[i] + 1
    elif words[i:i + 1] == ["{"]:
        kind = receiver_type(scope, path, owner)
    else:
        kind = bindings.get(path[0])
    while kind and words[i:i + 1] == ["."] and i + 1 < len(words):
        field = words[i + 1]
        i += 2
        if i in pairs and words[i] == "(":
            if field != "clone" and not field.startswith("with_"):
                return None
            i = pairs[i] + 1
        else:
            kind = field_type(kind, field, containers)
    return kind


def statement_end(words, pairs, start):
    """Skip balanced expressions and grouped imports up to the outer semicolon."""
    while start < len(words) and words[start] not in (";", "}"):
        start = pairs.get(start, start) + 1
    return start


def local_binding(file, start, bindings, containers, owner, scope):
    words, _, pairs = file
    sep = type_boundary(words, pairs, start, (":", "=", ";", "}"))
    if sep >= len(words) or words[sep] not in (":", "="):
        return None
    if words[start] == "(":
        # AppState::new returns (state, activity_rx, playback_progress_rx).
        name = start + 1
    elif words[start:start + 2] == ["State", "("]:
        name = start + 2
    elif words[start + 1:start + 2] == ["{"]:
        name = start
    elif words[sep - 1].isidentifier():
        name = sep - 1
    else:
        return None
    if words[name] == "mut":
        name += 1
    if words[sep] == ":":
        stop = type_boundary(words, pairs, sep + 1, ("=", ";"))
        kind = receiver_type(scope, receiver_path(words[sep + 1:stop]), owner)
    else:
        kind = initializer_type(words, pairs, sep + 1, bindings, containers, owner, scope)
    # A shadowing let does not take effect inside its own initializer.
    end = statement_end(words, pairs, sep + 1)
    if words[end:end + 1] == [";"]:
        if words[start + 1:start + 2] == ["{"] and start + 1 in pairs:
            struct = containers.get(receiver_type(scope, (words[start],), owner), {})
            fields = {}
            for a, b in field_ranges(words, pairs, start + 1):
                if a < b and words[a] in struct and words[b - 1].isidentifier():
                    fields[words[b - 1]] = struct[words[a]]
            return end, fields
        return end, {words[name]: kind}
    return None


def method_call(words, field):
    return words[field + 1:field + 2] == ["("] or words[field + 1:field + 3] == ["::", "<"]


def state_access(words, pos, bindings, containers, fields):
    """Resolve a field at pos, including ctx.state.inner.db and ApiState autoderef."""
    first = pos - 2
    while first >= 2 and words[first - 1] == ".":
        first -= 2
    kind = bindings.get(words[first])
    for i in range(first + 2, pos, 2):
        kind = field_type(kind, words[i], containers)
    field = words[pos]
    if kind == "ApiState":
        if (field == "inner" and words[pos + 1:pos + 2] == ["."] and pos + 2 < len(words)
                and words[pos + 2] in fields["AppState"] and not method_call(words, pos + 2)):
            return None  # Attribute the chained access to the actual AppState field.
        if field in fields["ApiState"]:
            return kind
        kind = "AppState"
    if kind == "AppState" and field in fields[kind]:
        return kind
    return None


def scan_state_file(file, path, module, blocks, containers, fields, uses, candidates):
    words, lines, pairs = file
    names = fields["ApiState"].keys() | fields["AppState"].keys()
    scopes, bodies, pending = [], {}, {}
    scope = blocks[-1]
    owner, function, bindings = None, None, {}
    for i, word in enumerate(words):
        if i in pending:
            bindings.update(pending.pop(i))
        if word == "impl" and function is None:
            body = item_boundary(words, pairs, i + 1)
            if body in pairs and body not in bodies:
                bodies[body] = (impl_type(words, pairs, i + 1, scope), None, {})
        elif word == "fn" and (signature := function_signature(words, pairs, i)):
            args, body = signature
            params = function_parameters(file, args, owner, scope)
            bodies[body] = (owner, words[i + 1], params)
        elif word == "{":
            scopes.append((owner, function, bindings, scope))
            scope = blocks.get(i, scope)
            if i in bodies:
                owner, function, bindings = bodies.pop(i)
            else:
                bindings = bindings.copy()
        elif word == "}" and scopes:
            owner, function, bindings, scope = scopes.pop()
        elif function and word == "let" and words[i - 1] not in ("if", "while", "&"):
            binding = local_binding(file, i + 1, bindings, containers, owner, scope)
            if binding:
                end, names_by_binding = binding
                pending[end] = names_by_binding
        elif function and word in names and i >= 2 and words[i - 1] == "." and not method_call(words, i):
            kind = state_access(words, i, bindings, containers, fields)
            site = f"{module} / {function}"
            if kind:
                uses[f"{site} / {kind} / {word}"].append((path, lines[i]))
            elif words[i - 2] == ")":
                candidates[site][f"call result .{word}"].append((path, lines[i]))
            elif (words[i - 2].endswith("state") or words[i - 2] in ("app", "inner")) and word != "inner":
                reason = f"unresolved {words[i - 2]}.{word}"
                candidates[site][reason].append((path, lines[i]))
        elif function and word == "app_state" and words[i - 1] == ".":
            candidates[f"{module} / {function}"]["app_state() return type"].append((path, lines[i]))


def composition_violations(package, src, files):
    for path, file in files.items():
        relative = path.relative_to(src).as_posix()
        forbidden = {"AppState", "ApiState"}
        if package == "emby-api":
            forbidden.update({"emby_db", "emby_media", "emby_metadata", "emby_scanner",
                              "emby_library", "emby_clouddrive", "ServiceFactory", "ServiceWiring"})
        if not ((package == "emby-app" and relative == "assembly.rs") or
                (package == "emby-api" and relative == "router.rs")):
            forbidden.add("HttpServices")
        in_import = False
        for i, name in enumerate(file.words):
            if name == "use":
                in_import = True
            elif name == ";":
                in_import = False
            if name in forbidden:
                yield path, file.lines[i], "b15-composition", f"{name} is forbidden in {package}/{relative}"
            if name == "ServiceFactory" and package == "emby-app" and relative != "assembly.rs":
                # Builder impls and imports are fine. A factory must never be a
                # runtime field, parameter or a wrapped dependency of a worker.
                if in_import and file.words[i + 1:i + 2] != ["as"]:
                    continue
                start = i
                while start >= 2 and file.words[start - 1] == "::":
                    start -= 2
                if not start or file.words[start - 1] not in ("impl", "struct"):
                    yield path, file.lines[i], "b15-composition", "inject scoped services instead of ServiceFactory"


def scan_sources(root, fields, composition=None):
    uses, routes = defaultdict(list), {}
    candidates: dict[str, Occurrences] = defaultdict(lambda: defaultdict(list))
    for package, member in workspace_packages(root).items():
        if package in B15_TEST_MEMBERS:
            continue
        src = member / "src"
        files = production_sources(src)
        if composition is not None:
            composition.extend(composition_violations(package, src, files))
        scopes = crate_scopes(src, files)
        if package == "emby-api":
            routes = route_occurrences(root, files, scopes)
        containers = state_containers(files, scopes)
        for path, file in files.items():
            module = "::".join(module_name(src, path)) or path.stem
            scan_state_file(
                file, path, f"{package} / {module}", scopes[path], containers, fields, uses, candidates,
            )
    return uses, routes, candidates


def collect_state_uses(root: Path) -> dict[str, int]:
    fields = state_declarations(root)
    uses, _, _ = scan_sources(root, {name: fields.get(name, {}) for name in STATE_SOURCES})
    return {key: len(sites) for key, sites in uses.items()}


def has_call_arguments(words, pairs, i):
    """Check for arguments after the last path segment and any turbofish."""
    if words[i + 1:i + 3] == ["::", "<"]:
        i = type_boundary(words, pairs, i + 3, (">",))
    return words[i + 1:i + 2] == ["("]


def is_call(words, pairs, i):
    """Exclude methods, path tails and declarations from bare calls."""
    if i and (words[i - 1] in (".", "::") or words[i - 1] in ITEM_DECLARATIONS):
        return False
    return has_call_arguments(words, pairs, i)


def pattern_names(words, start, end):
    """Extract value bindings from a pattern, ignoring constructors and paths."""
    for i in range(start, end):
        if (i > 0 and words[i - 1] == "::") or (i + 1 < end and words[i + 1] in ("::", "(", "{", ":")):
            continue
        if words[i].isidentifier() and words[i] not in ("mut", "ref", "_"):
            yield words[i]


def pattern_separator(words, pairs, i):
    """Locate the initializer after a let pattern or a for loop's in keyword."""
    separator = "in" if words[i] == "for" else "="
    sep = type_boundary(words, pairs, i + 1, (separator, ";", "{"))
    if sep in pairs and words[sep] == "{":  # e.g. for Handler { check } in handlers
        sep = pairs[sep] + 1
    return sep if words[sep:sep + 1] == [separator] else None


BLOCK_PREFIXES = {
    "=", "in", "&", "|", "!", "+", "-", "*", "/", "%", "^", "<", ">", ":", ",",
    ";", "(", "[", "{", "@", ".", "unsafe", "async", "move", "const", "try", "loop",
    "match", "else", "return", "break", "yield",
}


def header_bounds(words, pairs, start):
    """Find the body brace and the first top-level && in a Rust control-flow header."""
    chain = None
    i = start
    while i < len(words):
        word = words[i]
        if word in (";", "}", ")", "]"):
            return None
        if word == "let":
            sep = pattern_separator(words, pairs, i)
            if sep is None:
                return None
            i = sep + 1
            continue
        if word in ("match", "if", "while", "for"):
            sep = pattern_separator(words, pairs, i) if word == "for" else i
            if sep is None:
                return None
            inner = header_bounds(words, pairs, sep + 1)
            if inner is None:
                return None
            # Skip the nested body. An else-if is another nested header, and
            # an else block is an expression introduced by the else keyword.
            i = pairs[inner[0]] + 1
            continue
        if word == "{":
            if i not in pairs:
                return None
            # A postfix ? leaves the preceding expression complete.
            previous = i - 1
            while previous >= start and words[previous] == "?":
                previous -= 1
            starts_block = previous < start or words[previous] in BLOCK_PREFIXES
            # A brace after a complete operand starts the control-flow body.
            if not starts_block:
                return i, chain
        if chain is None and i > start and words[i:i + 2] == ["&", "&"]:
            chain = i
        i = pairs.get(i, i) + 1
    return None


def pattern_scope(words, pairs, i):
    """Activate a pattern after its initializer, through the chain and body."""
    sep = pattern_separator(words, pairs, i)
    if sep is None:  # Includes impl Trait for Type.
        return None
    bounds = header_bounds(words, pairs, sep + 1)
    if bounds is None:
        return None
    body, chain = bounds
    names = dict.fromkeys(pattern_names(words, i + 1, sep), True)
    return names, body, chain if words[i] == "let" else None


def closure_scope(words, pairs, i):
    """Find a closure's parameters and the end of its block or expression body."""
    if words[i - 1] not in ("(", "[", "{", "=", ",", "move", "async", "return", ">", ":"):
        return None
    start = i + 1
    names = {}
    while start < len(words):
        end = type_boundary(words, pairs, start, (",", "|", ";", "}"))
        if end >= len(words) or words[end] not in (",", "|"):
            return None
        colon = type_boundary(words, pairs, start, (":", ",", "|"))
        names.update(dict.fromkeys(pattern_names(words, start, colon), True))
        if words[end] == "|":
            break
        start = end + 1
    if not names:
        return None
    body = end + 1
    if words[body:body + 2] == ["-", ">"]:
        body = item_boundary(words, pairs, body + 2)
    if body in pairs and words[body] == "{":
        return names, pairs[body] + 1
    while body < len(words) and words[body] not in (",", ";", ")", "]", "}"):
        if words[body:body + 2] == ["::", "<"]:
            body = type_boundary(words, pairs, body + 2, (">",))
        body = pairs.get(body, body) + 1
    return names, body


def route_references(file, blocks):
    """Resolve paths in item scopes and apply local value shadows only to bare calls."""
    words, lines, pairs = file
    scope = blocks[-1]
    values: ChainMap[str, bool] = ChainMap()
    stack = []
    fn_bodies, variants = set(), set()
    block_values, pending = {}, {}
    chain_starts, value_restores = {}, {}
    i = 0
    while i < len(words):
        if i in value_restores:
            values = value_restores.pop(i)
        if i in pending:
            values.maps[0].update(pending.pop(i))
        public = words[i] == "pub"
        i = after_visibility(words, pairs, i)
        if i == len(words):
            break
        word = words[i]
        if word == "use":
            end = statement_end(words, pairs, i + 1)
            for full, _, line in parse_use_tree(words, lines, pairs, i + 1, end):
                yield scope.route_path(full), line, public
            i = end + 1
            continue
        if word == "fn" and (signature := function_signature(words, pairs, i)):
            args, body = signature
            fn_bodies.add(body)
            block_values[body] = {
                name: True
                for start, colon, _ in parameter_ranges(words, pairs, args)
                for name in pattern_names(words, start, colon)
            }
        elif word == "enum":
            body = item_boundary(words, pairs, i + 1)
            if body in pairs:
                variants.update(start for start, _ in field_ranges(words, pairs, body))
        elif word == "for" or (word == "let" and i > 0 and words[i - 1] in ("if", "while", "&")):
            if pattern := pattern_scope(words, pairs, i):
                names, body, chain = pattern
                block_values.setdefault(body, {}).update(names)
                if chain is not None:
                    chain_starts[chain] = names, body
        elif word == "let":
            sep = type_boundary(words, pairs, i + 1, (":", "=", ";"))
            end = statement_end(words, pairs, sep)
            pending[end] = dict.fromkeys(pattern_names(words, i + 1, sep), True)
        elif word == "|" or i in chain_starts:
            temporary = chain_starts.pop(i) if i in chain_starts else closure_scope(words, pairs, i)
            if temporary:
                names, end = temporary
                value_restores.setdefault(end, values)
                values = values.new_child(names)
        elif word == "{":
            stack.append((scope, values))
            block = blocks[i]
            bindings = block_values.pop(i, {})
            if block.module != scope.module or i in fn_bodies:
                values = ChainMap(bindings)
            else:
                # Block items take precedence over outer locals. Patterns and
                # subsequent lets can in turn shadow these items.
                local = {
                    name: False for name, alias in block.value_bindings.maps[0].items()
                    if alias.target(value=True)
                }
                local.update(bindings)
                values = values.new_child(local)
            scope = block
        elif word == "}" and stack:
            scope, values = stack.pop()
        elif word.isidentifier():
            full = rust_path(words, i)
            if len(full) > 1:
                end = i + 2 * (len(full) - 1)
                call = has_call_arguments(words, pairs, end)
                yield scope.route_path(full, prefer_value=call), lines[i], False
                i = end
            elif (
                i not in variants and is_call(words, pairs, i)
                and not values.get(word) and scope.value_bindings.get(word)
            ):
                yield scope.resolve(full, value=True), lines[i], False
        i += 1


def route_occurrences(root: Path, files=None, scopes=None) -> Occurrences:
    src = root / B15_PRODUCTION_MEMBERS["emby-api"] / "src"
    routes = src / "routes"
    if files is None:
        files = production_sources(src)
    if scopes is None:
        scopes = crate_scopes(src, files)

    result = defaultdict(list)
    # Keep diagnostic locations in source order even when indexing files in reverse.
    for path, file in sorted(files.items()):
        if not path.is_relative_to(routes) or path == routes / "mod.rs":
            continue
        source = path.relative_to(routes).with_suffix("").parts[0]
        for full, line, public in route_references(file, scopes[path]):
            if len(full) < 2 or full[0] != "routes" or full[1] in ("*", source):
                continue
            if len(full) == 2 and not public:
                continue
            symbol = "::".join(full[2:]) or "self"
            result[f"{source} / {full[1]} / {symbol}"].append((path, line))
    return result


def collect_route_edges(root: Path) -> dict[str, int]:
    return {key: len(sites) for key, sites in route_occurrences(root).items()}


CATALOG_PLAYBACK_MODULES = {
    "items", "browse", "collections", "playlists", "views", "library", "virtual_libraries",
    "external_lists", "taxonomy", "images", "access", "display", "misc", "sessions", "streaming",
    "videos", "media_info", "subtitles", "encoding", "direct_link", "range", "playback_reporting",
    "scrobble", "users", "devices", "cover_generator", "image_store", "media_read", "bif",
    "item_dto", "library_helpers", "resource_ids", "smart_collections", "track_selection",
    "user_helpers", "media_io", "catalog", "artwork", "session", "delivery", "activity", "encoder",
}


def cleanup_wave(key: str) -> str:
    parts = key.split(" / ")
    if len(parts) == 3:
        source, target, _ = parts
        if source in CATALOG_PLAYBACK_MODULES or target in CATALOG_PLAYBACK_MODULES:
            return "W3"
        return "W4" if "metadata" in (source, target) else "W5"

    package, module = parts[:2]
    domain = module.removeprefix("routes::").split("::")[0]
    if package == "emby-api" and module == "state::branding":
        return "W3"
    if ((package == "emby-db" and module.startswith("repo::tasks"))
            or (package == "linlang-server" and domain == "scheduled_tasks")
            or parts[:3] == ["linlang-server", "workers", "start_scheduled_task_runner"]
            or (package == "emby-api" and module.startswith("routes::system::tasks"))):
        return "W1"
    if (package == "emby-core" or (package == "emby-metadata" and domain == "provider")
            or parts[:3] == ["emby-app", "metadata_scrape", "provider_bundle"]
            or (package == "emby-app" and domain == "tasks")
            or (package == "emby-api" and domain in ("middleware", "state"))):
        return "W2"
    if parts[:3] == ["emby-app", "runtime", "catalog_access"]:
        return "W3"
    if domain in CATALOG_PLAYBACK_MODULES:
        return "W3"
    if domain in ("metadata", "metadata_scrape", "opensubtitles", "scraper",
                  "metadata_resume", "episode_catch_up"):
        return "W4"
    return "W5"


def b15_snapshot(edges, fields, uses, routes, candidates):
    def records(occurrences):
        return {key: {"count": len(sites), "wave": cleanup_wave(key)}
                for key, sites in occurrences.items()}

    return {
        "schema_version": 1,
        "wave": "W5",
        "production_packages": sorted(B15_PRODUCTION_MEMBERS),
        "production_edges": sorted([a, b] for a, b in edges if a in B15_PRODUCTION_MEMBERS),
        "test_packages": {
            name: sorted(b for a, b in edges if a == name) for name in B15_TEST_MEMBERS
        },
        "state_fields": {name: sorted(fields[name]) for name in STATE_SOURCES},
        "state_uses": records(uses),
        "route_edges": records(routes),
        "manual_audit": {
            "limitations": [
                "Review generic trait bounds such as ImageStoreContext and FromRef extractors.",
                "Check untyped closure parameters, pattern bindings and macro-expanded field accesses.",
                "Resolve cross-crate type aliases and same-named structs in different modules.",
                "Check method-return receivers and indirect borrows with Rust type information.",
                "Candidates flag state-like names and call results for review. Some belong to unrelated types.",
            ],
            "candidates": {
                site: {reason: len(locations) for reason, locations in reasons.items()}
                for site, reasons in candidates.items()
            },
        },
    }


def valid_b15_snapshot(data, edges) -> bool:
    """A malformed allowance must never disable a comparison or grant an unlimited count."""
    def strings(value):
        return isinstance(value, list) and all(isinstance(s, str) and s for s in value)

    if not isinstance(data, dict) or data.get("wave") != "W5":
        return False
    if type(data.get("schema_version")) is not int or data["schema_version"] != 1:
        return False
    if data.get("production_packages") != sorted(B15_PRODUCTION_MEMBERS):
        return False
    if data.get("production_edges") != sorted(
        [a, b] for a, b in edges if a in B15_PRODUCTION_MEMBERS
    ):
        return False
    if data.get("test_packages") != {
        name: sorted(b for a, b in edges if a == name) for name in B15_TEST_MEMBERS
    }:
        return False
    fields = data.get("state_fields")
    if not isinstance(fields, dict) or fields.keys() != STATE_SOURCES.keys():
        return False
    if any(value != [] for value in fields.values()):
        return False
    if data.get("state_uses") != {} or data.get("route_edges") != {}:
        return False
    audit = data.get("manual_audit")
    if not isinstance(audit, dict) or not strings(audit.get("limitations")) or not audit["limitations"]:
        return False
    if not isinstance(audit.get("candidates"), dict):
        return False
    for site, reasons in audit["candidates"].items():
        if not isinstance(site, str) or not site.strip() or not isinstance(reasons, dict) or not reasons:
            return False
        for reason, count in reasons.items():
            if not isinstance(reason, str) or not reason.strip() or type(count) is not int or count < 1:
                return False
    return True


def b15_violations(root: Path, *, write_baseline: bool = False):
    baseline = root / B15_BASELINE
    try:
        members = list(workspace_manifests(root))
        declarations = list(internal_dependencies(root, members))
    except (OSError, ValueError) as error:
        yield root / "Cargo.toml", 1, "b15-workspace-member", f"cannot read workspace: {error}"
        return
    problems = list(workspace_violations(root, members, declarations))
    yield from problems
    edges = {edge for edge, _, _ in declarations}
    fields = {name: {} for name in STATE_SOURCES}
    if not write_baseline:
        try:
            saved = json.loads(baseline.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            yield baseline, getattr(error, "lineno", 1), "b15-baseline", f"cannot read baseline: {error}"
            return
        if not valid_b15_snapshot(saved, edges):
            yield baseline, 1, "b15-baseline", "invalid B-15 snapshot schema or workspace graph"
            return
    if write_baseline and problems:
        return

    composition = []
    uses, routes, candidates = scan_sources(root, fields, composition)
    yield from composition
    # A refreshed reference budget must never legitimize mutual router imports.
    pairs = {}
    for key, sites in routes.items():
        source, target, _ = key.split(" / ")
        pairs.setdefault((source, target), sites[0])
    mutual = [(a, b) for a, b in pairs if a < b and (b, a) in pairs]
    for a, b in sorted(mutual):
        path, line = pairs[a, b]
        yield path, line, "b15-mutual-routers", f"{a} <-> {b}"
    if write_baseline:
        if composition or routes:
            for key, sites in routes.items():
                path, line = sites[0]
                yield path, line, "b15-route-edge", f"cannot baseline cross-router call {key}"
            return
        snapshot = b15_snapshot(edges, fields, uses, routes, candidates)
        if not valid_b15_snapshot(snapshot, edges):
            yield baseline, 1, "b15-baseline", "cannot register retired state or router dependencies"
            return
        baseline.parent.mkdir(parents=True, exist_ok=True)
        baseline.write_text(
            json.dumps(snapshot, sort_keys=True, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8", newline="\n",
        )
        return

    for name, locations in fields.items():
        for field, (path, line) in locations.items():
            if field not in saved["state_fields"][name]:
                yield path, line, "b15-state-field", f"unregistered state field {name}.{field}"
    for section, rule, occurrences in (
        ("state_uses", "b15-state-use", uses),
        ("route_edges", "b15-route-edge", routes),
    ):
        for key, sites in occurrences.items():
            allowed = saved[section].get(key, {}).get("count", 0)
            for path, line in sites[allowed:]:
                yield path, line, rule, f"{key} (found {len(sites)}, allowed {allowed})"

    registered = saved["manual_audit"]["candidates"]
    for site, reasons in candidates.items():
        for reason, locations in reasons.items():
            allowed = registered.get(site, {}).get(reason, 0)
            for path, line in locations[allowed:]:
                yield (
                    path, line, "b15-manual-audit",
                    f"{site} / {reason} (found {len(locations)}, allowed {allowed}); "
                    "review receiver type or update manual_audit",
                )


def excluded_ignored_test(reason: str, body: list[str]) -> bool:
    reason = reason.lower()
    if any(marker in reason for marker in ("redis", "clouddrive", "live local")):
        return True
    markers = (
        "linlang_backup_test_database_url", "linlang_backup_test", "pg_dump", "pg_restore",
        "redis_test_url", "clouddrive_live_url",
    )
    evidence = reason + " " + " ".join(body).lower()
    return any(marker in evidence for marker in markers)


class CargoTestTarget(NamedTuple):
    kind: str
    name: str
    path: Path
    test_enabled: bool
    bench_enabled: bool
    proc_macro: bool = False

    def matches_selector(self, kind: str, name: str | None) -> bool:
        if kind == "tests":
            return self.test_enabled
        if kind == "benches":
            return self.bench_enabled
        if kind == "all-targets":
            return True
        return kind == self.kind and (name is None or name == self.name)


def cargo_test_targets(member: Path) -> list[CargoTestTarget]:
    """Keep each harness's identity, even when targets share a source file."""
    manifest = member / "Cargo.toml"
    src = member / "src"
    data = tomllib.loads(manifest.read_text(encoding="utf-8")) if manifest.is_file() else {}
    package, lib = data.get("package", {}), data.get("lib", {})
    package_name = package.get("name", member.name)
    targets = set()

    def add(kind: str, name: str, path: Path, config: dict) -> None:
        # Explicit selectors can run a target even when both eligibility flags are false.
        targets.add(CargoTestTarget(
            kind, name, path,
            test_enabled=config.get("test", kind in ("lib", "bin", "test")),
            bench_enabled=config.get("bench", kind in ("lib", "bin", "bench")),
            proc_macro=kind == "lib" and config.get("proc-macro", False),
        ))

    if "lib" in data or package.get("autolib", True):
        lib_name = lib.get("name", package_name.replace("-", "_"))
        add("lib", lib_name, member / lib.get("path", "src/lib.rs"), lib)

    for kind, plural, base in (
        ("bin", "bins", src / "bin"), ("test", "tests", member / "tests"),
        ("example", "examples", member / "examples"), ("bench", "benches", member / "benches"),
    ):
        defaults = {p.parent.name: p for p in base.glob("*/main.rs")}
        defaults.update((p.stem, p) for p in base.glob("*.rs"))
        if kind == "bin" and (src / "main.rs").is_file():
            defaults[package_name] = src / "main.rs"
        explicit = set()
        for target in data.get(kind, []):
            default = defaults.pop(target.get("name"), None)
            path = member / target["path"] if "path" in target else default
            if path is not None:
                explicit.add(path)
                add(kind, target.get("name", path.stem), path, target)
        if package.get(f"auto{plural}", True):
            for name, path in defaults.items():
                if path not in explicit:
                    add(kind, name, path, {})
    return sorted(target for target in targets if target.path.is_file())


def cargo_test_roots(member: Path) -> set[Path]:
    return {target.path for target in cargo_test_targets(member)}


# rustc 1.101.0 --test --print cfg on x86_64-unknown-linux-gnu.
PG19_TARGET_CFG = {
    "panic": "unwind",
    "target_os": "linux",
    "target_family": "unix",
    "target_env": "gnu",
    "target_vendor": "unknown",
    "target_pointer_width": "64",
    "target_endian": "little",
    "target_arch": "x86_64",
    "target_abi": "",
    "target_feature": frozenset({"fxsr", "sse", "sse2"}),
    "target_has_atomic": frozenset({"8", "16", "32", "64", "ptr"}),
    "target_has_atomic_primitive_alignment": frozenset({"8", "16", "32", "64", "ptr"}),
}


def cfg_string(literal: str) -> str | None:
    """Decode a Rust string token for comparison with the CI target values."""
    if raw := re.fullmatch(r'r(#*)"(.*)"\1', literal, re.S):
        return raw[2]
    if len(literal) < 2 or literal[0] != '"' or literal[-1] != '"':
        return None

    def unescape(match):
        if digits := match[1] or match[2]:
            return chr(int(digits.replace("_", ""), 16))
        return {"n": "\n", "r": "\r", "t": "\t", "0": "\0"}.get(match[3], match[3] or "")

    try:
        return re.sub(r"""\\(?:x([0-7][\da-fA-F])|u\{([\da-fA-F_]+)\}|([nrt0'"\\])|\r?\n\s*)""",
                      unescape, literal[1:-1])
    except ValueError:
        return None


def cfg_not(value: bool | None) -> bool | None:
    return None if value is None else not value


def cfg_and(*values: bool | None) -> bool | None:
    if False in values:
        return False
    return None if None in values else True


def cfg_or(*values: bool | None) -> bool | None:
    if True in values:
        return True
    return None if None in values else False


def cfg_eval(expr: list[str], *, proc_macro: bool = False, native_off: bool = False) -> bool | None:
    """Evaluate either the PG19 target or all targets without native probing."""
    if native_off:
        if len(expr) == 1:
            return {"true": True, "false": False}.get(expr[0])
        if len(expr) == 3 and expr[1] == "=":
            return False if expr[0] == "feature" and cfg_string(expr[2]) == "native-probe" else None
    if len(expr) == 1:
        if expr[0] == "proc_macro":
            return proc_macro
        if expr[0] in ("test", "debug_assertions", "unix", "true"):
            return True
        if expr[0] in ("windows", "miri", "doc", "doctest", "false"):
            return False
        return None
    if len(expr) == 3 and expr[1] == "=":
        value = cfg_string(expr[2])
        if value is None:
            return None
        if expr[0] == "feature":
            return False
        if expr[0] in PG19_TARGET_CFG:
            target = PG19_TARGET_CFG[expr[0]]
            return value in target if isinstance(target, frozenset) else value == target
        return None
    if len(expr) < 3 or expr[1] != "(" or expr[-1] != ")":
        return None
    values = [cfg_eval(arg, proc_macro=proc_macro, native_off=native_off) for arg in arguments(expr)]
    if expr[0] == "all":
        return cfg_and(*values)
    if expr[0] == "any":
        return cfg_or(*values)
    if len(values) == 1:
        if expr[0] == "cfg":
            return values[0]
        if expr[0] == "not":
            return cfg_not(values[0])
    return None


def cfg_active(expr: list[str], *, possible: bool = False, proc_macro: bool = False) -> bool:
    value = cfg_eval(expr, proc_macro=proc_macro)
    return value is not False if possible else value is True


def test_build_attr_entries(
    attrs, guard: bool | None = True, *, possible: bool = False, proc_macro: bool = False,
):
    """Expand cfg_attr, retaining uncertain guards for the safety inventory."""
    for pos, inner, attr in attrs:
        if attr[:2] == ["cfg_attr", "("]:
            args = arguments(attr)
            next_guard = cfg_and(guard, cfg_eval(next(args, []), proc_macro=proc_macro))
            if next_guard is not False:
                nested = ((pos, inner, arg) for arg in args)
                yield from test_build_attr_entries(
                    nested, next_guard, possible=possible, proc_macro=proc_macro,
                )
        elif guard is True:
            yield attr, True
        elif guard is None:
            # A guarded cfg requires (!guard OR cfg), so it cannot rule out possible reachability.
            if possible:
                if attr[:2] != ["cfg", "("]:
                    yield attr, None
            elif attr[:2] == ["path", "="] or (
                attr[:2] == ["cfg", "("]
                and cfg_or(cfg_not(guard), cfg_eval(attr, proc_macro=proc_macro)) is not True
            ):
                yield ["cfg", "(", "false", ")"], True


def test_build_attributes(
    attrs, guard: bool | None = True, *, possible: bool = False, proc_macro: bool = False,
):
    for attr, _ in test_build_attr_entries(attrs, guard, possible=possible, proc_macro=proc_macro):
        yield attr


def ignored_test_items(
    path: Path, module=(), directory=None, ancestors=frozenset(), *,
    possible: bool = False, proc_macro: bool = False,
):
    """Follow declarations from a test target. Only cycles on the current path are skipped."""
    resolved = path.resolve()
    if not path.is_file() or resolved in ancestors:
        return
    ancestors = ancestors | {resolved}
    words, _ = lex(path.read_text(encoding="utf-8"))
    pairs = delimiter_pairs(words)

    def items(prefix, directory, path_base, i):
        while i < len(words) and words[i] != "}":
            i, raw = attributes(words, pairs, i)
            entries = list(test_build_attr_entries(raw, possible=possible, proc_macro=proc_macro)) if raw else []
            if any(a[:2] == ["cfg", "("] and not cfg_active(a, possible=possible, proc_macro=proc_macro)
                   for a, _ in entries):
                i = skip_test_item(words, pairs, i, raw[0][1])
                continue
            if raw and raw[0][1]:
                continue
            if i >= len(words):
                break
            i = declaration_keyword(words, after_visibility(words, pairs, i))
            if i + 2 < len(words) and words[i] == "mod":
                name, delimiter = words[i + 1:i + 3]
                child = (*prefix, name)
                explicit = [(p, guard) for a, guard in entries if (p := path_attribute(a, path_base))]
                if not possible:
                    explicit = explicit[:1]
                # A conditional redirect leaves the default path reachable unless another path is certain.
                use_default = not any(guard is True for _, guard in explicit)
                if delimiter == "{":
                    bases = {p for p, _ in explicit}
                    if use_default:
                        bases.add(directory / name)
                    for base in sorted(bases):
                        yield from items(child, base, base, i + 3)
                elif delimiter == ";":
                    # Only an implicit foo.rs owns foo/ for its child modules.
                    targets = {(p, p.parent) for p, _ in explicit}
                    if use_default:
                        target = directory / f"{name}.rs"
                        if not target.is_file():
                            target = directory / name / "mod.rs"
                        targets.add((target, directory / name))
                    for target, base in sorted(targets):
                        yield from ignored_test_items(
                            target, child, base, ancestors, possible=possible, proc_macro=proc_macro,
                        )
                i = pairs.get(i + 2, i + 2) + 1
                continue
            if words[i:i + 2] == ["include", "!"] and i + 2 in pairs:
                end = pairs[i + 2]
                args = words[i + 3:end]
                if args and args[1:] in ([], [","]):
                    if target := rust_path_literal(args[0], path.parent):
                        yield from ignored_test_items(
                            target, prefix, target.parent, ancestors, possible=possible, proc_macro=proc_macro,
                        )
                i = end + 1
                continue
            if words[i:i + 1] == ["fn"] and (signature := function_signature(words, pairs, i)):
                _, body = signature
                paths = [a[:a.index("(")] if "(" in a else a for a, _ in entries]
                reasons = [
                    a[2] if len(a) == 3 and a[1] == "=" else ""
                    for a, _ in entries if a[:1] == ["ignore"]
                ]
                if reasons and any(p == ["test"] or p[-2:] == ["::", "test"] for p in paths):
                    body_words = words[body + 1:pairs[body]]
                    excluded = any(excluded_ignored_test(reason, body_words) for reason in reasons)
                    yield "::".join((*prefix, words[i + 1])), excluded
                i = pairs[body] + 1
            else:
                i = pairs.get(i, i) + 1

    yield from items(module, directory or path.parent, path.parent, 0)


def ignored_test_targets(member: Path | None, *, possible: bool = False, commands=()):
    """Audit default test targets plus any additional targets explicitly selected by CI."""
    pg, excluded = defaultdict(set), defaultdict(set)
    if member is not None:
        for target in cargo_test_targets(member):
            if not target.test_enabled and not any(c.selects_target({target}) for c in commands):
                continue
            for name, skip in ignored_test_items(target.path, possible=possible, proc_macro=target.proc_macro):
                (excluded if skip else pg)[name].add(target)
    for name in pg.keys() & excluded.keys():
        pg[name] -= excluded[name]
        if not pg[name]:
            del pg[name]
    return pg, excluded


def ignored_test_inventory(member: Path | None, *, possible: bool = False) -> tuple[set[str], set[str]]:
    pg, excluded = ignored_test_targets(member, possible=possible)
    return set(pg), set(excluded)


def collect_ignored_pg_tests(root: Path, package: str) -> set[str]:
    return ignored_test_inventory(workspace_packages(root).get(package))[0]


def workflow_fields(lines):
    """Read direct mapping keys only, retaining the indented body of each field."""
    fields = {}
    if lines:
        indent = len(lines[0]) - len(lines[0].lstrip())
        for line in lines:
            if line[indent:].startswith(" "):
                body.append(line)
            else:
                key, _, value = line.strip().partition(":")
                body = []
                fields[key.strip("'\"")] = value.strip(), body
    return fields


def workflow_scalar(field, *, script=False):
    """Fold continuation lines and decode just the outer YAML scalar."""
    value, block = field
    # The optional indentation and chomping indicators do not change the block style.
    multiline = value.startswith(("|", ">"))
    separator = "\n" if value.startswith("|") else " "
    lines = block if multiline else [value, *block]
    if multiline and script:
        return separator.join(line.strip() for line in lines)

    # Preserve quoted hashes and strip comments before folding, so a comment on
    # the first line cannot hide a continuation of the condition.
    text = "\n".join(line.strip() for line in lines)
    text = re.sub(
        r"""'(?:[^']|'')*'|"(?:[^"\\]|\\.)*"|(?<!\S)#[^\n]*""",
        lambda match: "" if match[0].startswith("#") else match[0], text,
    )
    value = separator.join(line.strip() for line in text.splitlines() if line.strip())
    if multiline:
        return value
    if quoted := re.fullmatch(r"'((?:[^']|'')*)'", value):
        return quoted[1].replace("''", "'")
    if re.fullmatch(r'"(?:[^"\\]|\\.)*"', value):
        return json.loads(value)
    return value


def workflow_value(field, env):
    value = workflow_scalar(field).strip()
    if value.startswith("${{") and value.endswith("}}"):
        expression = value[3:-2].strip()
        if expression.startswith("env."):
            return env.get(expression[4:], value)
        return workflow_scalar((expression, []))
    return value


def workflow_condition(fields):
    if "if" not in fields:
        return "unconditional"
    # Quotes inside a GitHub expression denote a string, even in ${{ 'false' }}.
    value = workflow_scalar(fields["if"]).strip()
    if value.startswith("${{") and value.endswith("}}"):
        inner = value[3:-2]
        if "${{" not in inner and "}}" not in inner:
            value = inner.strip()
    value = value.lower()
    if value in ("true", "success()", "always()"):
        return "unconditional"
    if value in ("false", "0", "", "null", "!true"):
        return "disabled"
    return "conditional"


def workflow_env(fields, inherited):
    inline, block = fields.get("env", ("", []))
    inline = workflow_scalar((inline, []))
    if inline.startswith("{") and inline.endswith("}"):
        block = [pair.strip() for pair in inline[1:-1].split(",")]
    return inherited | {
        key: workflow_value(field, inherited) for key, field in workflow_fields(block).items()
    }


def workflow_steps(job):
    """Audit every run step. Only unconditional steps can establish coverage."""
    env = workflow_env(job, {})
    _, lines = job.get("steps", ("", []))
    steps = []
    for line in lines:
        if line.lstrip().startswith("- ") and line.index("-") == lines[0].index("-"):
            steps.append([line.replace("- ", "  ", 1)])
        elif steps:
            steps[-1].append(line)

    for step in steps:
        fields = workflow_fields(step)
        if "run" in fields:
            yield workflow_condition(fields), workflow_env(fields, env), workflow_scalar(fields["run"], script=True)


def shell_commands(script):
    for line in script.replace("\\\n", " ").splitlines():
        lexer = shlex.shlex(line, posix=True, punctuation_chars=";&|")
        lexer.whitespace_split = True
        args = []
        for word in lexer:
            if word in (";", "&&", "||", "|", "&"):
                if args:
                    yield args
                args = []
            else:
                args.append(word)
        if args:
            yield args


FFMPEG_ENV = {"PKG_CONFIG_LIBDIR", "BINDGEN_EXTRA_CLANG_ARGS"}
FFMPEG_DEV = {"libavcodec-dev", "libavformat-dev", "libavutil-dev"}


def standalone_job(job):
    """A single clean runner must execute both tests as separate Cargo commands."""
    if (workflow_condition(job) != "unconditional" or "continue-on-error" in job
            or FFMPEG_ENV.intersection(workflow_env(job, {}))):
        return False
    covered = set()
    for condition, env, script in workflow_steps(job):
        if FFMPEG_ENV.intersection(env):
            return False
        for args in shell_commands(script):
            if "install" in args and any(a.split("=")[0].split(":")[0] in FFMPEG_DEV for a in args):
                return False
            if any(word.partition("=")[0] in FFMPEG_ENV and "=" in word for word in args):
                return False
            if condition != "unconditional" or args[:2] != ["cargo", "test"]:
                continue
            packages = list(option_values(args, "-p", "--package"))
            if len(packages) != 1 or "--locked" not in args:
                continue
            package = packages[0]
            if package == "emby-media" and "--no-default-features" not in args:
                continue
            allowed = {"-p", "--package", package, "--locked", "--no-default-features"}
            if all(arg in allowed for arg in args[2:]):
                covered.add(package)
    return {"emby-media", "emby-cover-render"} <= covered


def delivery_violations(root):
    docker = root / "docker/Dockerfile"
    release = root / ".github/workflows/release.yml"
    selections = set()
    server = root / B15_PRODUCTION_MEMBERS["linlang-server"]
    if docker.is_file() and (release.is_file() or server.is_dir()):
        yield from server_build_violations(docker, docker=True, selections=selections)
    if release.is_file():
        yield from server_build_violations(release, selections=selections)
    elif root.resolve() == ROOT.resolve():
        yield release, 1, "b15-native-build", "missing release workflow"
    if release.is_file() and docker.is_file() and len(selections) > 1:
        yield release, 1, "b15-native-build", "Docker and Release server builds must select identical features"
    ci = root / ".github/workflows/ci.yml"
    if not ci.is_file():
        if root.resolve() == ROOT.resolve():
            yield ci, 1, "b15-standalone-ci", "missing CI workflow"
        return
    lines = [s for s in ci.read_text(encoding="utf-8").splitlines()
             if s.strip() and not s.lstrip().startswith("#")]
    fields = workflow_fields(lines)
    jobs = workflow_fields(fields.get("jobs", ("", []))[1])
    if "verify" not in jobs and root.resolve() != ROOT.resolve():
        return
    if not FFMPEG_ENV.intersection(workflow_env(fields, {})):
        for name, (_, body) in jobs.items():
            if name in ("verify", "pg19-integration") or not any("emby-cover-render" in s for s in body):
                continue
            try:
                if standalone_job(workflow_fields(body)):
                    return
            except ValueError as error:
                yield ci, 1, "b15-standalone-ci", f"cannot parse {name}: {error}"
    yield ci, 1, "b15-standalone-ci", "run both locked standalone tests unconditionally without FFmpeg SDK"


def postgres_database(url: str) -> str:
    if not re.match(r"^postgres(?:ql)?://", url, re.I) or re.search(r"\s", url):
        return ""
    try:
        parsed = urlsplit(url)
        if (parsed.netloc and not parsed.hostname) or parsed.port == 0:
            return ""
    except ValueError:
        return ""
    name = unquote(parsed.path.removeprefix("/"))
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,63}", name):
        return ""
    for key, value in parse_qsl(parsed.query, keep_blank_values=True):
        if key in ("database", "dbname") and value != name:
            return ""
    return name


class Pg19Command(NamedTuple):
    package: str
    test_database: str | None
    fallback_database: str | None
    filters: tuple[str, ...]
    exact: bool
    skips: tuple[str, ...]
    unconditional: bool
    workspace_wide: bool
    target_selectors: tuple[tuple[str, str | None], ...]

    def matches(self, name: str, patterns: tuple[str, ...]) -> bool:
        return any(name == pattern if self.exact else pattern in name for pattern in patterns)

    def selects(self, name: str) -> bool:
        return (not self.filters or self.matches(name, self.filters)) and not self.matches(name, self.skips)

    def selects_target(self, targets: set[CargoTestTarget]) -> bool:
        selectors = self.target_selectors or (("tests", None),)
        return any(target.matches_selector(kind, name) for target in targets for kind, name in selectors)


SEMVER_NUMBER = r"0|[1-9][0-9]*"
SEMVER_IDENTIFIERS = r"[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*"
CARGO_VERSION = re.compile(
    rf"(?P<major>{SEMVER_NUMBER})"
    rf"(?:\.(?P<minor>{SEMVER_NUMBER})"
    rf"(?:\.(?P<patch>{SEMVER_NUMBER})"
    rf"(?:-(?P<pre>{SEMVER_IDENTIFIERS}))?"
    rf"(?:\+(?P<build>{SEMVER_IDENTIFIERS}))?"
    r")?)?"
)


def cargo_version_matches(actual: str, requested: str) -> bool:
    """Match a Cargo package ID's partial or full version against a manifest SemVer."""
    if not isinstance(actual, str) or not isinstance(requested, str):
        return False
    have = CARGO_VERSION.fullmatch(actual)
    want = CARGO_VERSION.fullmatch(requested)
    if not have or have["patch"] is None or not want or have["pre"] != want["pre"]:
        return False
    # Numeric prerelease identifiers forbid leading zeros. Build metadata permits them.
    if have["pre"] and any(re.fullmatch(r"0[0-9]+", part) for part in have["pre"].split(".")):
        return False
    return all(want[key] is None or have[key] == want[key] for key in ("major", "minor", "patch", "build"))


def cargo_package_matches(spec: str, package_versions: dict[str, str | None]) -> set[str]:
    if "@" in spec:
        name, requested = spec.split("@", 1)
        if not name or not requested or any(char in name for char in "*?["):
            raise ValueError(f"invalid versioned Cargo package selector {spec!r}")
        actual = package_versions.get(name) if isinstance(package_versions, dict) else None
        matches = {name} if cargo_version_matches(actual, requested) else set()
    else:
        matches = {name for name in package_versions if fnmatch.fnmatchcase(name, spec)}
    if not matches:
        raise ValueError(f"Cargo package selector {spec!r} matches no workspace packages")
    return matches


def cargo_ignored_tests(args, env, packages, *, unconditional=True):
    """Cargo's positional test name and libtest's filters are passed to the same harness."""
    if "--" not in args:
        return
    split = args.index("--")
    cargo, harness = args[:split], args[split + 1:]
    if "--no-run" in cargo or "--list" in harness:
        return
    if not {"--ignored", "--include-ignored"}.intersection(harness):
        return
    specs, excluded = [], []
    whole_workspace = False
    filters, skips, selectors = [], [], []
    target_flags = {"--lib": "lib", "--bins": "bin", "--tests": "tests", "--examples": "example",
                    "--benches": "benches", "--doc": "doc", "--all-targets": "all-targets"}
    values = {"-j", "--jobs", "--features", "-F", "--manifest-path", "--target", "--target-dir",
              "--profile", "--color", "--config", "--test-threads", "--format", "--logfile", "-Z"}
    for flags, is_cargo in ((cargo, True), (harness, False)):
        words = iter(flags)
        for word in words:
            flag, eq, value = word.partition("=")
            if is_cargo and flag in ("--workspace", "--all"):
                whole_workspace = True
            elif is_cargo and flag in ("-p", "--package", "--exclude"):
                target = excluded if flag == "--exclude" else specs
                target.append(value if eq else next(words, ""))
            elif is_cargo and word.startswith("-p"):
                specs.append(word[2:])
            elif is_cargo and flag in target_flags:
                selectors.append((target_flags[flag], None))
            elif is_cargo and flag in ("--bin", "--test", "--example", "--bench"):
                selectors.append((flag[2:], value if eq else next(words, "")))
            elif not is_cargo and flag == "--skip":
                skips.append(value if eq else next(words, ""))
            elif flag in values and not eq:
                next(words, None)
            elif not word.startswith("-"):
                filters.append(word)
    # A broad glob is unsafe, but only its actual matches participate in the DB audit.
    workspace_wide = whole_workspace or not specs
    selected = set(packages) if workspace_wide else set()
    for spec in specs:
        matches = cargo_package_matches(spec, packages)
        selected.update(matches)
        if len(matches) > 1:
            workspace_wide = True
    for spec in excluded:
        selected.difference_update(cargo_package_matches(spec, packages))
    if not selected:
        raise ValueError("ignored tests select no workspace packages")
    test_db = postgres_database(env["TEST_DATABASE_URL"]) if "TEST_DATABASE_URL" in env else None
    fallback = postgres_database(env["DATABASE_URL"]) if "DATABASE_URL" in env else None
    for package in sorted(selected):
        yield Pg19Command(package, test_db, fallback, tuple(filters), "--exact" in harness,
                          tuple(skips), unconditional, workspace_wide, tuple(selectors))


def pg19_ci(source, packages):
    lines = [s for s in source.splitlines() if s.strip() and not s.lstrip().startswith("#")]
    for key in ("jobs", "pg19-integration"):
        _, lines = workflow_fields(lines).get(key, ("", []))
    job = workflow_fields(lines)
    job_condition = workflow_condition(job)
    services = workflow_fields(job.get("services", ("", []))[1])
    postgres = workflow_fields(services.get("postgres", ("", []))[1])
    if workflow_scalar(postgres.get("image", ("", []))) != "postgres:19-trixie":
        raise ValueError("pg19-integration requires postgres:19-trixie")
    databases, commands = set(), []
    for condition, env, script in workflow_steps(job):
        unconditional = job_condition == condition == "unconditional"
        loops = {}
        for args in shell_commands(script):
            if args[0] == "for" and args[2:3] == ["in"]:
                loops[args[1]] = args[3:]
                continue
            if args[0] == "done":
                loops.clear()
                continue
            if args[0] == "do":
                args = args[1:]
            local = env.copy()
            if args[:1] == ["env"]:
                args = args[1:]
            while args and "=" in args[0]:
                key, value = args.pop(0).split("=", 1)
                local[key] = value
            if args[:2] == ["cargo", "test"]:
                commands.extend(cargo_ignored_tests(args[2:], local, packages, unconditional=unconditional))
            elif not unconditional:
                continue
            elif args[:1] == ["createdb"] or (args[:2] == ["docker", "exec"] and "createdb" in args):
                opts = iter(args[args.index("createdb") + 1:])
                for word in opts:
                    if word in ("-U", "--username", "-T", "--template", "-h", "--host",
                                "-p", "--port", "-O", "--owner", "-E", "--encoding", "--maintenance-db"):
                        next(opts, None)
                    elif not word.startswith("-"):
                        if word.startswith("$"):
                            databases.update(loops.get(word[1:].strip("{}"), []))
                        else:
                            databases.add(word)
                        break
    return job_condition, databases, commands


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def named_fields(entry, *keys):
    return isinstance(entry, dict) and all(nonempty(entry.get(key)) for key in keys)


def pg19_group_errors(groups, destinations, possible_inventory, databases, commands):
    owners = defaultdict(set)
    for name, group in groups.items():
        if (not nonempty(name) or not named_fields(group, "package", "database")
                or group.get("environment") != "TEST_DATABASE_URL" or "filter" not in group
                or (group["filter"] is not None and not nonempty(group["filter"]))):
            yield f"invalid ci_group {name!r}"
            continue
        package, database, selector = group["package"], group["database"], group["filter"]
        if package == "emby-app" and selector != APP_PG19_FILTER:
            yield f"{name}: emby-app requires filter {APP_PG19_FILTER!r}"
        owners[database].add(package)
        runs = [c for c in commands if c.unconditional and not c.workspace_wide
                and c.package == package and c.test_database == database
                and (selector is None or selector in c.filters)]
        if not runs:
            yield f"{name}: no unconditional ignored CI tests for {package} on {database} (filter {selector!r})"
        for owner, test, targets in destinations[name]:
            if owner != package:
                yield f"{name}: expected package {package}, found {owner} for {test}"
            if selector and selector not in test:
                yield f"{name}: filter {selector!r} misses {test}"
            if runs and targets and not any(c.selects_target(targets) and c.selects(test) for c in runs):
                yield f"{name}: CI filters do not run {test}"

    # Conditional and additional steps can still run, including suites outside the ledger.
    if any(c.workspace_wide for c in commands):
        yield "pg19-integration forbids workspace-wide ignored tests. Select packages with -p or --package."
    for command in commands:
        if command.package == "emby-app" and (
            not command.filters or any(not f.startswith(APP_PG19_FILTER) for f in command.filters)
        ):
            yield f"emby-app: ignored CI tests must be scoped to {APP_PG19_FILTER!r}"
        targets = {command.test_database, command.fallback_database} - {None}
        if not targets or "" in targets:
            yield f"{command.package}: missing or invalid PostgreSQL URL in TEST_DATABASE_URL or DATABASE_URL"
        elif len(targets) > 1:
            yield f"{command.package}: TEST_DATABASE_URL and DATABASE_URL point to different databases"
        for database in targets:
            if database:
                owners[database].add(command.package)
        _, excluded = possible_inventory(command.package)
        if any(command.selects_target(targets) and command.selects(test)
               for test, targets in excluded.items()):
            yield f"{command.package}: CI must filter out ignored backup/live-service tests"

    for database, packages in sorted(owners.items()):
        names = ", ".join(sorted(packages))
        if (not database.endswith("_test")
                or database.lower() in ("linlang_ci_test", "linlang_backup_test", "linger_live_test")):
            yield f"{names}: {database} is not a disposable PG19 test database"
        if database not in databases:
            yield f"{names}: pg19-integration does not unconditionally create {database}"
        if len(packages) > 1:
            yield f"PG19 database {database} is shared by {names}"


def pg19_registration_errors(data, definite_inventory, possible_inventory, destinations):
    counts = Counter()
    origins, registered, migrated = set(), set(), set()

    def register(dest, label):
        if not named_fields(dest, "package", "test", "ci_group"):
            yield f"{label}: invalid destination"
            return
        owner, test, group = dest["package"], dest["test"], dest["ci_group"]
        if (owner, test) in registered:
            yield f"duplicate destination {owner} {test}"
        registered.add((owner, test))
        if owner == "emby-app" and not test.startswith(APP_PG19_FILTER):
            yield f"{label}: expected a test under {APP_PG19_FILTER}"
        if group not in data["ci_groups"]:
            yield f"{label}: unknown ci_group {group!r}"
        # A possible exclusion disqualifies only the harness in which it occurs.
        excluded = possible_inventory(owner)[1].get(test, set())
        targets = definite_inventory(owner)[0].get(test, set()) - excluded
        destinations[group].append((owner, test, targets))
        if not targets and excluded:
            yield f"{owner} {test}: backup/live-service tests must not be registered as PG19"
        elif not targets:
            yield f"{label}: missing ignored PG19 test {owner} {test}"

    for index, entry in enumerate(data["tests"]):
        if (not named_fields(entry, "origin_package", "origin_file", "origin_test")
                or entry.get("kind") != "pg19" or entry.get("environment") != "TEST_DATABASE_URL"
                or not isinstance(entry.get("destinations"), list) or not entry["destinations"]
                or ("notes" in entry and not nonempty(entry["notes"]))):
            yield f"invalid PG19 entry tests[{index}]"
            continue
        package, path, name = entry["origin_package"], entry["origin_file"], entry["origin_test"]
        origin = package, path, name
        if origin in origins:
            yield f"duplicate origin {package} {path} {name}"
        origins.add(origin)
        counts[path] += 1
        moving = name in B15_W1_PG19_MIGRATION_ORIGINS
        expected_owner = "emby-app" if moving else "linlang-server"
        for dest in entry["destinations"]:
            yield from register(dest, name)
            if named_fields(dest, "package", "test"):
                if dest["package"] != expected_owner:
                    yield f"{name}: W1 requires all destinations in {expected_owner}"
                elif moving:
                    migrated.add(dest["test"])

    if sum(owner == "linlang-server" for owner, _ in registered) != 24:
        yield "W1 requires exactly 24 linlang-server PG19 destinations"

    for index, entry in enumerate(data.get("additional_tests", [])):
        label = f"additional_tests[{index}]"
        if (not isinstance(entry, dict) or entry.get("kind") != "pg19"
                or entry.get("environment") != "TEST_DATABASE_URL"
                or ("notes" in entry and not nonempty(entry["notes"]))):
            yield f"invalid PG19 entry {label}"
            continue
        yield from register(entry, label)

    expected = {path: len(names) for path, names in B15_SERVER_PG19_ORIGINS.items()}
    if (data.get("origin_counts") != expected or counts != expected
            or any(type(n) is not int for n in data["origin_counts"].values())):
        yield f"origin_counts and registered tests must match {expected}"
    for path, names in B15_SERVER_PG19_ORIGINS.items():
        for name in sorted(names):
            if ("linlang-server", path, name) not in origins:
                yield f"missing frozen server origin {path} {name}"
    migrations = data.get("w1_migration_origins")
    if (not isinstance(migrations, list) or not all(map(nonempty, migrations))
            or Counter(migrations) != Counter(B15_W1_PG19_MIGRATION_ORIGINS)):
        yield "w1_migration_origins must contain exactly the four frozen W1 task origins"

    if len(migrated) < 5:
        yield "the four W1 origins require at least five distinct emby-app destinations"
    packages = {"linlang-server", "emby-app"}
    packages.update(group["package"] for group in data["ci_groups"].values()
                    if named_fields(group, "package"))
    for package in sorted(packages):
        label = "server" if package == "linlang-server" else package
        for test in sorted(possible_inventory(package)[0]):
            if (package, test) not in registered:
                yield f"unregistered ignored {label} PG19 test {test}"

    documented = set()
    for entry in data.get("excluded_tests", []):
        if not named_fields(entry, "package", "test", "environment"):
            yield "invalid excluded_tests entry"
            continue
        owner, test = entry["package"], entry["test"]
        if ((owner, test) in documented or test not in possible_inventory(owner)[1]
                or entry["environment"] == "TEST_DATABASE_URL"):
            yield f"invalid or duplicate excluded test {owner} {test}"
        documented.add((owner, test))


def pg19_ledger_violations(root: Path):
    path = root / B15_PG19_LEDGER
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        yield path, getattr(error, "lineno", 1), PG19_RULE, f"cannot read ledger: {error}"
        return
    if (not isinstance(data, dict) or type(data.get("schema_version")) is not int
            or data["schema_version"] != 1 or data.get("wave") != "W5"
            or not isinstance(data.get("tests"), list) or not isinstance(data.get("ci_groups"), dict)
            or not isinstance(data.get("additional_tests", []), list)
            or not data["ci_groups"] or not isinstance(data.get("excluded_tests", []), list)):
        yield path, 1, PG19_RULE, "invalid PG19 ledger schema"
        return

    try:
        members = list(workspace_manifests(root))
        packages = {name: path.parent for name, path, *_ in members if name}
        versions = package_versions(root, members)
        workflow = root / ".github/workflows/ci.yml"
        condition, databases, commands = pg19_ci(workflow.read_text(encoding="utf-8"), versions)
        package_commands = defaultdict(list)
        for command in commands:
            package_commands[command.package].append(command)

        @cache
        def definite_inventory(package):
            return ignored_test_targets(packages.get(package), commands=package_commands[package])

        @cache
        def possible_inventory(package):
            return ignored_test_targets(packages.get(package), possible=True, commands=package_commands[package])

        destinations = defaultdict(list)
        for error in pg19_registration_errors(data, definite_inventory, possible_inventory, destinations):
            yield path, 1, PG19_RULE, error
        if condition != "unconditional":
            yield workflow, 1, PG19_RULE, f"pg19-integration job is {condition}, must be unconditional"
        for error in pg19_group_errors(data["ci_groups"], destinations, possible_inventory, databases, commands):
            yield path, 1, PG19_RULE, error
    except (OSError, ValueError) as error:
        yield path, 1, PG19_RULE, f"cannot check PostgreSQL workspace or workflow: {error}"


def main(
    argv: list[str] | None = None,
    *,
    max_api_route_complexity_exemptions: int = MAX_API_ROUTE_COMPLEXITY_EXEMPTIONS,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT, help="workspace root")
    parser.add_argument(
        "--write-b15-baseline", action="store_true",
        help="explicitly replace scripts/b15-boundaries.json with the current workspace snapshot",
    )
    args = parser.parse_args(argv)
    root = args.root
    try:
        violations = list(manifest_violations(root))
        violations.extend(delivery_violations(root))
    except tomllib.TOMLDecodeError as error:
        violations = [(root / "Cargo.toml", 1, "workspace-manifest", f"invalid manifest: {error}")]
    violations.extend(source_violations(root, max_api_route_complexity_exemptions))
    if (args.write_b15_baseline or root.resolve() == ROOT.resolve()
            or (root / B15_BASELINE).is_file()
            or ((root / "Cargo.toml").is_file() and (root / "crates/emby-server/Cargo.toml").is_file())):
        violations.extend(b15_violations(root, write_baseline=args.write_b15_baseline and not violations))
    if root.resolve() == ROOT.resolve() or (root / B15_PG19_LEDGER).is_file():
        violations.extend(pg19_ledger_violations(root))
    for path, line, rule, message in violations:
        relative = path.relative_to(root).as_posix()
        print(f"{relative}:{line}: {rule}: {message}", file=sys.stderr)
    print(f"Architecture boundaries: {len(violations)} violations")
    return int(bool(violations))


if __name__ == "__main__":
    raise SystemExit(main())
