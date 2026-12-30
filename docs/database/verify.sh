#!/usr/bin/env bash
# 用官方镜像起独立的本地套接字实例。无网络、无宿主机数据库连接、无持久卷。
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
case "${1:-19}" in
  19) image=postgres:19-trixie ;;
  18) image=postgres:18-trixie ;;
  *) echo "Usage: $0 [19|18] [--counts]" >&2; exit 2 ;;
esac
case "${2:-}" in
  '') files=(verify.sql) ;;
  --counts) files=(verify.sql counts.sql) ;;
  *) echo "Unknown option: $2" >&2; exit 2 ;;
esac
{
  for migration in ../../migrations/pg19/[0-9]*.sql; do
    echo 'BEGIN;'
    cat "$migration"
    echo 'COMMIT;'
  done
  cat "${files[@]}"
} | docker run --rm -i --network none --user postgres \
  --tmpfs /var/lib/postgresql --tmpfs /tmp:rw,mode=1777,size=512m \
  --entrypoint bash "$image" -ec '
    export PGDATA=/tmp/cluster PGHOST=/tmp PGUSER=postgres
    export DATABASE_URL=postgresql:///linlang_design_test TEST_DATABASE_URL=postgresql:///linlang_design_test
    initdb --encoding=UTF8 --locale=C.UTF-8 --auth-local=peer --auth-host=reject >/dev/null
    pg_ctl -l /tmp/server.log -o "-c listen_addresses= -k /tmp" -w start
    trap "pg_ctl -m fast -w stop" EXIT
    createdb linlang_design_test
    psql -X -v ON_ERROR_STOP=1 -qAt "$TEST_DATABASE_URL" -c "SHOW server_version" -f -
    dropdb linlang_design_test
  '
