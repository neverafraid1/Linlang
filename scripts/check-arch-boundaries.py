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
LOWER_CRATES = (
    "emby-core", "emby-dto", "emby-db", "emby-media", "emby-scanner",
    "emby-metadata", "emby-clouddrive",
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
    excluded = test_only_modules(src, modules)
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


def sqlx_path(module, full, aliases):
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
    if full[:1] == ("sqlx",):
        return full
    for end in range(1, len(full) + 1):
        if target := aliases.get(base + full[:end]):
            return target + full[end:]
    return None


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


def sqlx_aliases(src, files):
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
            resolved = sqlx_path(module, full, aliases)
            # The allowed pool is a type, not a module alias. Its inherent
            # methods (e.g. PgPool::connect_lazy) import no other SQLx symbols.
            if resolved and resolved != ("sqlx", "PgPool"):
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

    sqlx = sqlx_aliases(src, files)
    for path, (words, lines, pairs, aliases, bindings) in files.items():
        module = module_name(src, path)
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
