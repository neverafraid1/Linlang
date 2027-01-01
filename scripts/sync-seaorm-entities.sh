#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

if [[ -n "${CARGO_HOME:-}" && -d "${CARGO_HOME}/bin" ]]; then
  export PATH="${CARGO_HOME}/bin:${PATH}"
fi
if [[ -d "${HOME}/.cargo/bin" ]]; then
  export PATH="${HOME}/.cargo/bin:${PATH}"
fi

if ! command -v sea-orm-cli >/dev/null 2>&1; then
  echo "sea-orm-cli 2.0.4 is required on PATH (install with: cargo install sea-orm-cli --version 2.0.4 --locked --no-default-features --features codegen,sqlx-postgres,runtime-tokio)" >&2
  exit 1
fi

SEA_VER="$(sea-orm-cli --version)"
if [[ "$SEA_VER" != "sea-orm-cli 2.0.4"* ]]; then
  echo "Expected sea-orm-cli 2.0.4, got: $SEA_VER" >&2
  exit 1
fi

BASE_DB_URL="${TEST_DATABASE_URL:-${DATABASE_URL:-}}"
if [[ -z "$BASE_DB_URL" ]]; then
  echo "Set TEST_DATABASE_URL or DATABASE_URL to a local/test PostgreSQL 19 connection URL" >&2
  exit 1
fi

# Preserve optional query parameters while targeting maintenance `postgres` and a disposable `*_test` DB.
URL_QUERY=""
if [[ "$BASE_DB_URL" == *\?* ]]; then
  URL_QUERY="?${BASE_DB_URL#*\?}"
  # libpq accepts percent-encoded option names and can override the URL path.
  python3 -c '
import re, sys
from urllib.parse import unquote

if re.search(r"[?&](?:dbname|service)=", unquote(sys.stdin.read()), re.IGNORECASE):
    sys.exit("Refusing libpq dbname/service query override in URL")
' <<< "$URL_QUERY"
fi
BASE_NO_QUERY="${BASE_DB_URL%%\?*}"
URL_PREFIX="${BASE_NO_QUERY%/*}"
TARGET_DB_NAME="${BASE_NO_QUERY##*/}"

if [[ -z "${TEST_DATABASE_URL:-}" && "$TARGET_DB_NAME" != *_test && "${ALLOW_NON_TEST_CODEGEN_DB:-0}" != "1" ]]; then
  echo "Refusing to use non-test DATABASE_URL ('$TARGET_DB_NAME'); set TEST_DATABASE_URL or ALLOW_NON_TEST_CODEGEN_DB=1" >&2
  exit 1
fi

ADMIN_URL="${URL_PREFIX}/postgres${URL_QUERY}"
server_version=$(psql -X "$ADMIN_URL" -Atqc 'SHOW server_version_num')
if [[ "$server_version" != 19[0-9][0-9][0-9][0-9] ]]; then
  echo "Expected PostgreSQL 19 for entity generation, got server_version_num=$server_version" >&2
  exit 1
fi
TEMP_DB="linlang_seaorm_codegen_${RANDOM}_$$_test"
CODEGEN_URL="${URL_PREFIX}/${TEMP_DB}${URL_QUERY}"

[[ $# == 0 ]] || { echo "Usage: $0" >&2; exit 2; }
GENERATED_DIR="crates/emby-db/src/entities"

work=$(mktemp -d)
db_created=0
cleanup() {
  local status=$?
  if (( db_created )); then
    psql -X "$ADMIN_URL" -q -v ON_ERROR_STOP=1 -c "DROP DATABASE \"${TEMP_DB}\" WITH (FORCE);" || status=1
  fi
  rm -rf -- "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

psql -X "$ADMIN_URL" -q -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${TEMP_DB}\";"
db_created=1
export DATABASE_URL="$CODEGEN_URL" TEST_DATABASE_URL="$CODEGEN_URL"
db=(psql -X "$CODEGEN_URL" -q -v ON_ERROR_STOP=1)
if [[ "$("${db[@]}" -Atc 'SELECT current_database()')" != "$TEMP_DB" ]]; then
  echo "Unexpected code generation database" >&2
  exit 1
fi

for migration in migrations/pg19/[0-9]*.sql; do
    "${db[@]}" -1 -f "$migration" >/dev/null
done
"${db[@]}" -Atc "SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename COLLATE \"C\"" > "$work/tables"
[[ $(wc -l < "$work/tables") == 49 ]] || { echo "Expected 49 target tables" >&2; exit 1; }
# Stage and validate before changing any checked-in entity.
unset DATABASE_SCHEMA
sea-orm-cli generate entity --output-dir "$work/entities" \
  --ignore-tables "catalog_entries,person_profiles,tv_folder_scope" --with-prelude none --with-serde none --date-time-crate chrono >/dev/null
rustfmt --edition 2024 "$work/entities/mod.rs"
# sea-orm-codegen 2.0.4 maps the expression composite unique index
# `(item_type, lower(name))` on `taxonomy_items` as a single-column `unique`
# attribute on `item_type`. Strip that erroneous attribute before syncing.
python3 - "$work/entities" <<'PY'
from pathlib import Path
import json
import re
import sys

entities = Path(sys.argv[1])
p = entities / "taxonomy_items.rs"
text = p.read_text(encoding="utf-8")
updated = text.replace(
    '    #[sea_orm(column_type = "Text", unique)]\n    pub item_type: String,',
    '    #[sea_orm(column_type = "Text")]\n    pub item_type: String,',
)
p.write_text(updated, encoding="utf-8")

# Keep archive FKs on the owning side. The generated inverse edges would
# introduce archive-specific relations on the shared library model.
p = entities / "libraries.rs"
text = p.read_text(encoding="utf-8")
for table, variant in [("archive_jobs", "ArchiveJobs"), ("archive_tasks", "ArchiveTasks")]:
    text = text.replace(
        f'    #[sea_orm(has_many = "super::{table}::Entity")]\n    {variant},\n', ""
    ).replace(
        f'impl Related<super::{table}::Entity> for Entity {{\n'
        f'    fn to() -> RelationDef {{\n        Relation::{variant}.def()\n    }}\n}}\n\n', ""
    )
    if f"super::{table}::" in text:
        sys.exit(f"Unexpected generated inverse relation for {table}")
p.write_text(text, encoding="utf-8")

# Codegen omits CHECKs and defaults. Migration 011 uses one declaration
# per line with indented continuations. Keep SQL as the source of truth.
sql = Path("migrations/pg19/011_archive_and_wash.sql").read_text(encoding="utf-8")
sql = re.sub(r"(?m)^ *--.*\n", "", sql)
defaults = {
    "gen_random_uuid()": r'default_expr = "Expr::cust(\"gen_random_uuid()\")"',
    "now()": 'default_expr = "Expr::current_timestamp()"',
    "'{}'": 'default_value = "{}"',
}
tables = re.findall(r"CREATE TABLE IF NOT EXISTS public\.(archive_\w+) \(\n(.*?)\n\);", sql, re.S)
if len(tables) != 4:
    sys.exit("Expected four archive table definitions in migration 011")
for table, body in tables:
    p = entities / f"{table}.rs"
    text = p.read_text(encoding="utf-8")
    # Neither partial job index is an unconditional composite unique key.
    text = re.sub(r'(?:,\s*)?unique_key = "idx_archive_jobs_(?:active_source|terminal_fp)"', "", text)
    text = re.sub(r"    #\[sea_orm\(\s*\)\]\n", "", text)
    for line in re.split(r",\n(?=    \w)", body):
        declaration = " ".join(line.split()).replace("( ", "(").replace(" )", ")")
        column = declaration.split()[0]
        attrs = []
        if column == "recycle_paths":
            attrs.append('column_type = "Array(ColumnType::Text.into())"')
        if match := re.search(r" DEFAULT (\S+)", declaration):
            value = match[1]
            if value in defaults:
                attrs.append(defaults[value])
            elif value in ("true", "false") or value.isdecimal():
                attrs.append(f"default_value = {value}")
            else:
                sys.exit(f"Unsupported default for {table}.{column}: {value}")
        if declaration.startswith("CONSTRAINT archive_jobs_live_task "):
            column = "task_id"
            attrs.append("extra = " + json.dumps(declaration))
        elif " CHECK " in declaration:
            attrs.append("extra = " + json.dumps(declaration[declaration.index("CHECK "):]))
        if not attrs:
            continue
        field = re.compile(rf"(?m)^(?:    #\[sea_orm\(([^]]*)\)\]\n)?    pub {column}:")
        match = field.search(text)
        if not match:
            sys.exit(f"Missing generated field {table}.{column}")
        if match[1]:
            attrs.insert(0, match[1].strip().rstrip(","))
        annotation = ", ".join(attrs)
        text = field.sub(lambda _: f"    #[sea_orm({annotation})]\n    pub {column}:", text)
    p.write_text(text, encoding="utf-8")

# Reproduce both custom Debug implementations without reading checked-in
# models. Never emit a debug reference to stored credentials.
for table in ["archive_tasks", "user_notifications"]:
    p = entities / f"{table}.rs"
    text = p.read_text(encoding="utf-8").replace("Clone, Debug, PartialEq", "Clone, PartialEq")
    model, tail = text.split("\n}\n", 1)
    fields = re.findall(r"(?m)^    pub (\w+):", model)
    if table == "archive_tasks":
        fields = ["id", "name", "enabled"]
    debug = """
impl std::fmt::Debug for Model {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Model")
"""
    for name in fields:
        value = '"[REDACTED]"' if name in ("options", "custom_headers") else f"self.{name}"
        debug += f'            .field("{name}", &{value})\n'
    debug += "            .finish_non_exhaustive()" if table == "archive_tasks" else "            .finish()"
    p.write_text(model + "\n}\n" + debug + "\n    }\n}\n" + tail, encoding="utf-8")
PY
generated=("$work/entities"/*.rs)
rustfmt --edition 2024 "$work/entities/mod.rs"
sed -n 's/^pub mod \([a-z0-9_]*\);$/\1/p' "$work/entities/mod.rs" | LC_ALL=C sort > "$work/modules"
diff -u "$work/tables" "$work/modules"
mkdir -p "$GENERATED_DIR"
for file in "${generated[@]}"; do
  destination="$GENERATED_DIR/${file##*/}"
  if ! cmp -s "$file" "$destination"; then
    cp -- "$file" "$destination"
  fi
done
for file in "$GENERATED_DIR"/*.rs; do
  if [[ -f "$file" && ! -f "$work/entities/${file##*/}" ]] && grep -q '^//! .*@generated by sea-orm-codegen' "$file"; then
    rm -- "$file"
  fi
done
printf 'Synchronized %d SeaORM files in %s\n' "${#generated[@]}" "$GENERATED_DIR"
