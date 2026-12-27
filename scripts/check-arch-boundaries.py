#!/usr/bin/env python3
"""Check Docker workspace coverage, Cargo dependencies and Rust source boundaries."""

from __future__ import annotations

import argparse
import os
import re
import shlex
import sys
import tomllib
from itertools import pairwise
from pathlib import Path

try:
    from rust_lex import arguments, attributes, delimiter_pairs, skip_test_item, test_only, tokens
except ModuleNotFoundError:  # Loaded from the repository root by unittest.
    from scripts.rust_lex import arguments, attributes, delimiter_pairs, skip_test_item, test_only, tokens

ROOT = Path(__file__).resolve().parents[1]
# Post-extraction baseline in crates/emby-api/src/routes/ (down from 12 to 7).
MAX_API_ROUTE_COMPLEXITY_EXEMPTIONS = 7
LOWER_CRATES = (
    "emby-core", "emby-dto", "emby-db", "emby-media", "emby-scanner",
    "emby-metadata", "emby-clouddrive",
)
NON_DB_LOWER_CRATES = tuple(crate for crate in LOWER_CRATES if crate != "emby-db")
DEPENDENCY_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")
MIGRATED_SEAORM_REPOS = (
    "activity.rs",
    "api_keys.rs",
    "devices.rs",
    "episode_catalog.rs",
    "import_jobs.rs",
    "libraries.rs",
    "notifications.rs",
    "posterizarr.rs",
    "scrape_tracking.rs",
    "scrobble.rs",
    "sessions.rs",
    "settings.rs",
    "tasks.rs",
    "track_selections.rs",
    "users.rs",
)
FORBIDDEN_MIGRATED_SQLX_ITEMS = frozenset({
    "query",
    "query_as",
    "query_scalar",
    "QueryBuilder",
    "Transaction",
    "Executor",
    "FromRow",
})
SEAORM_RAW_SQL_CALLS = frozenset({
    "from_sql_and_values",
    "from_string",
    "execute_unprepared",
})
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
}
SOURCE_RULES = {
    "emby-api": ("emby-api-no-sqlx", {"sqlx", "sea_orm"}),
    "emby-app": ("emby-app-no-http", {"axum", "tower", "tower_http", "sea_orm", "sqlx"}),
    "emby-server": ("non-db-no-sea-orm", {"sea_orm"}),
    **{crate: ("non-db-no-sea-orm", {"sea_orm"}) for crate in NON_DB_LOWER_CRATES},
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


def dependencies(manifest: dict, inherited: dict):
    """Resolve package aliases while keeping the local key for diagnostics."""
    scopes = [((), manifest)]
    for target, tables in manifest.get("target", {}).items():
        scopes.append((("target", target), tables))
    for prefix, scope in scopes:
        for table in DEPENDENCY_TABLES:
            for name, spec in scope.get(table, {}).items():
                if isinstance(spec, dict) and spec.get("workspace"):
                    spec = inherited.get(name, spec)
                package = spec.get("package", name) if isinstance(spec, dict) else name
                yield (*prefix, table, name), package


def workspace_members(root: Path, patterns: list[str]):
    for pattern in patterns:
        member = Path(pattern).as_posix()
        if any(char in member for char in "*?["):
            for manifest in root.glob(f"{member}/Cargo.toml"):
                yield manifest.parent.relative_to(root).as_posix()
        else:
            yield member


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
    if not path.is_file():
        return

    rule = "dockerfile-workspace-members"
    inputs = docker_cache_inputs(path)
    if inputs is None:
        yield path, 1, rule, "missing cargo build for dependency cache"
        return
    copies, stubs = inputs
    members = set(workspace_members(root, workspace.get("members", [])))
    members.difference_update(workspace_members(root, workspace.get("exclude", [])))
    for member in sorted(members):
        manifest = (f"{member}/Cargo.toml", f"{member}/")
        if manifest not in copies:
            yield path, 1, rule, f"missing COPY {manifest[0]} {manifest[1]} before first cargo build"
        targets = [f"{member}/src/lib.rs", f"{member}/src/main.rs"]
        if member == "tests":
            targets = ["tests/integration.rs"]
        if stubs.isdisjoint(targets):
            expected = " or ".join(targets)
            yield path, 1, rule, f"missing placeholder for {expected} before first cargo build"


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
        for keys, package in dependencies(manifest, inherited):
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
            for keys, package in dependencies(manifest, inherited):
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


def path_attribute(attr: list[str], base: Path) -> Path | None:
    if len(attr) == 3 and attr[:2] == ["path", "="]:
        match = re.fullmatch(r'(?:r#*)?"([^"]+)"#*', attr[2])
        if match:
            return Path(os.path.normpath(base / match[1]))
    return None


def module_paths(attrs, directory: Path, path_base: Path, name: str, gated: bool):
    """A conditional path can select a test file without gating the default file."""
    for _, _, attr in attrs:
        if path := path_attribute(attr, path_base):
            yield path, gated
            return
        if attr[:2] == ["cfg_attr", "("]:
            args = arguments(attr)
            test_path = test_only(next(args, []))
            for arg in args:
                if path := path_attribute(arg, path_base):
                    yield path, gated or test_path
    yield directory / f"{name}.rs", gated
    yield directory / name / "mod.rs", gated


def module_declarations(
    words: list[str], pairs: dict[int, int], directory: Path, path_base: Path,
    i: int = 0, in_tests: bool = False,
):
    """Resolve external modules, descending into inline modules but skipping other bodies."""
    while i < len(words) and words[i] != "}":
        i, attrs = attributes(words, pairs, i)
        gated = in_tests or any(attr[:1] == ["cfg"] and test_only(attr) for _, _, attr in attrs)
        if attrs and attrs[0][1]:  # Inner #![cfg(test)] gates the entire module.
            in_tests = gated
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
            yield from module_paths(attrs, directory, path_base, name, gated)
        elif delimiter == "{":
            child = directory / name
            yield from module_declarations(words, pairs, child, child, i + 3, gated)
        i = pairs.get(i + 2, i + 2) + 1


def test_only_modules(src: Path, modules: dict[Path, list[tuple[Path, bool]]]) -> set[Path]:
    """Unresolved files and files reachable in any production build stay in scope."""
    production, tests = set(), set()
    pending = [(src / "lib.rs", False), (src / "main.rs", False)]
    while pending:
        path, gated = pending.pop()
        reached = tests if gated else production
        if path in reached or path not in modules:
            continue
        reached.add(path)
        pending.extend((child, gated or local_gate) for child, local_gate in modules[path])
    return tests - production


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


def source_violations(root: Path, ceiling: int):
    exemptions = []
    for crate, (rule, _) in SOURCE_RULES.items():
        src = root / "crates" / crate / "src"
        findings, modules = {}, {}
        for path in sorted(src.rglob("*.rs")):
            words, lines = lex(path.read_text(encoding="utf-8"))
            pairs = delimiter_pairs(words)
            findings[path] = scan_source(words, lines, pairs, crate)
            if crate == "emby-api":
                directory = path.parent
                if path.name != "mod.rs" and path not in (src / "lib.rs", src / "main.rs"):
                    directory = path.with_suffix("")
                modules[path] = list(module_declarations(words, pairs, directory, path.parent))

        excluded = test_only_modules(src, modules)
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
    yield from tests_source_violations(root)
    yield from migrated_repo_violations(root)


def api_tx_violations(root: Path):
    """Forbid direct emby_db::begin_tx / DbTransaction orchestration inside emby-api."""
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
    excluded = test_only_modules(src, modules)
    tx_symbols = {"begin_tx", "DbTransaction"}
    for path, (words, lines, pairs) in parsed.items():
        if path in excluded:
            continue
        i = 0
        while i < len(words):
            word = words[i]
            if word == "#":
                attr_end, attrs = attributes(words, pairs, i)
                if any(test_only(attr) or attr[:3] == ["tokio", "::", "test"] for _, _, attr in attrs):
                    i = skip_test_item(words, pairs, attr_end, attrs[0][1])
                    continue
            if (
                word == "emby_db"
                and words[i + 1:i + 2] == ["::"]
                and words[i + 2:i + 3]
                and words[i + 2] in tx_symbols
            ):
                sym = words[i + 2]
                yield path, lines[i], "emby-api-no-db-tx", f"emby-api must delegate {sym} transactions to emby-app"
            elif word == "use" and "emby_db" in words[i:min(len(words), i + 16)]:
                j = i + 1
                while j < len(words) and words[j] != ";":
                    if words[j] in tx_symbols:
                        yield path, lines[j], "emby-api-no-db-tx", f"emby-api must delegate {words[j]} transactions to emby-app"
                    j += 1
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


def migrated_repo_violations(root: Path):
    """Protect migrated SeaORM repos from sqlx query regressions and enforce allow-raw-sql guards."""
    repo_dir = root / "crates" / "emby-db" / "src" / "repo"
    if not repo_dir.is_dir():
        return

    for filename in MIGRATED_SEAORM_REPOS:
        path = repo_dir / filename
        if not path.is_file():
            continue
        words, lines = lex(path.read_text(encoding="utf-8"))
        for i, word in enumerate(words):
            if word == "trusted_sql" and words[i + 1:i + 2] == ["!"]:
                yield path, lines[i], "migrated-repo-no-sqlx", f"{filename} must not use trusted_sql!"
            elif word == "sqlx" and words[i + 1:i + 2] == ["::"]:
                nxt = words[i + 2] if i + 2 < len(words) else ""
                if nxt in FORBIDDEN_MIGRATED_SQLX_ITEMS:
                    yield path, lines[i], "migrated-repo-no-sqlx", f"{filename} must not use sqlx::{nxt}"
            elif word == "use":
                j = i + 1
                saw_sqlx = False
                while j < len(words) and words[j] != ";":
                    if words[j] == "sqlx":
                        saw_sqlx = True
                    elif saw_sqlx and words[j] in FORBIDDEN_MIGRATED_SQLX_ITEMS:
                        yield path, lines[j], "migrated-repo-no-sqlx", f"{filename} must not import sqlx::{words[j]}"
                    j += 1

    for path in sorted(repo_dir.rglob("*.rs")):
        raw_lines = path.read_text(encoding="utf-8").splitlines()
        words, lines = lex("\n".join(raw_lines))
        for i, word in enumerate(words):
            is_raw_call = (
                word in SEAORM_RAW_SQL_CALLS
                and i > 0
                and words[i - 1] in ("::", ".")
                and words[i + 1:i + 2] == ["("]
            )
            if not is_raw_call:
                continue
            line_no = lines[i]
            window_start = max(0, line_no - 6)
            window = "\n".join(raw_lines[window_start:line_no])
            if "arch-guard: allow-raw-sql(" not in window:
                yield (
                    path,
                    line_no,
                    "repo-raw-sql-guard",
                    f"{word}() requires adjacent '// arch-guard: allow-raw-sql(<reason>)' comment",
                )


def main(
    argv: list[str] | None = None,
    *,
    max_api_route_complexity_exemptions: int = MAX_API_ROUTE_COMPLEXITY_EXEMPTIONS,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT, help="workspace root")
    root = parser.parse_args(argv).root
    violations = [
        *manifest_violations(root),
        *source_violations(root, max_api_route_complexity_exemptions),
    ]
    for path, line, rule, message in violations:
        relative = path.relative_to(root).as_posix()
        print(f"{relative}:{line}: {rule}: {message}", file=sys.stderr)
    print(f"Architecture boundaries: {len(violations)} violations")
    return int(bool(violations))


if __name__ == "__main__":
    raise SystemExit(main())
