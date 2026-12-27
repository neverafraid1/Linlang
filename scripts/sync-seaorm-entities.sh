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
  echo "Set TEST_DATABASE_URL or DATABASE_URL to a local/test PostgreSQL 18 connection URL" >&2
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
TEMP_DB="linlang_seaorm_codegen_${RANDOM}_$$_test"
CODEGEN_URL="${URL_PREFIX}/${TEMP_DB}${URL_QUERY}"

GENERATED_DIR="crates/emby-db/src/entities"
mkdir -p "$GENERATED_DIR"

shopt -s nullglob
originals=("$GENERATED_DIR"/*.rs)
backup_dir="$(mktemp -d)"
backup_ready=0
db_created=0

cleanup() {
  local status=$?
  if (( db_created )); then
    psql -X "$ADMIN_URL" -q -v ON_ERROR_STOP=0 -c "DROP DATABASE IF EXISTS \"${TEMP_DB}\" WITH (FORCE);" >/dev/null 2>&1 || true
  fi
  if (( status != 0 && backup_ready )); then
    mkdir -p "$GENERATED_DIR" && rm -f -- "$GENERATED_DIR"/*.rs || true
    if (( ${#originals[@]} )); then
      cp -pP -- "$backup_dir"/*.rs "$GENERATED_DIR/" || true
    fi
  fi
  rm -rf -- "$backup_dir"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if (( ${#originals[@]} )); then
  cp -pP -- "${originals[@]}" "$backup_dir/"
fi
backup_ready=1

psql -X "$ADMIN_URL" -q -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${TEMP_DB}\";"
db_created=1

ACTUAL_DB=$(psql -X "$CODEGEN_URL" -Atqc "SELECT current_database();")
if [[ "$ACTUAL_DB" != "$TEMP_DB" ]]; then
  echo "Refusing to migrate unexpected database '$ACTUAL_DB' (expected '$TEMP_DB')" >&2
  exit 1
fi

for migration in migrations/*.sql; do
  psql -X "$CODEGEN_URL" -q -1 -v ON_ERROR_STOP=1 -f "$migration" >/dev/null
done

rm -f -- "$GENERATED_DIR"/*.rs
sea-orm-cli generate entity \
  --database-url "$CODEGEN_URL" \
  --output-dir "$GENERATED_DIR" \
  --ignore-tables _sqlx_migrations,person_library_set_counts,person_count_dirty \
  --with-serde none \
  --date-time-crate chrono >/dev/null

cargo fmt --package emby-db

generated_files=("$GENERATED_DIR"/*.rs)
if (( ${#generated_files[@]} < 42 )); then
  echo "Expected at least 42 generated entity files in $GENERATED_DIR, got ${#generated_files[@]}" >&2
  exit 1
fi

printf 'Synchronized %d SeaORM files in %s\n' "${#generated_files[@]}" "$GENERATED_DIR"
