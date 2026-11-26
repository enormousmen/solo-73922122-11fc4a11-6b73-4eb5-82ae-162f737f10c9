#!/usr/bin/env bash
# 本机连接池自测：两个互相独立、均可写的 PostgreSQL 15 实例 A/B。
# 连接复用/限额/驱逐/接管后路由只依赖“两个节点都能连”，不需要流复制；
# 切换状态机本身由 tests/ 下的假适配器单测覆盖。
set -euo pipefail

PGROOT="${PGROOT:-/workspace/.local-pg/pgroot}"
PGBIN="$PGROOT/usr/lib/postgresql/15/bin"
export LD_LIBRARY_PATH="$PGROOT/usr/lib/x86_64-linux-gnu"
export PATH="$PGBIN:$PATH"

BASE="${POOLTEST_BASE:-/workspace/pgpool}"
A_PORT="${A_PORT:-55480}"
B_PORT="${B_PORT:-55481}"
APP_USER=app; APP_PASS=apppass; APP_DB=appdb
mkdir -p "$BASE/sock"; chmod 700 "$BASE" 2>/dev/null || true

start_node() {
  local name="$1" port="$2" dir="$BASE/$1"
  rm -rf "$dir"
  initdb -D "$dir" -U postgres --auth=trust --no-locale --encoding=UTF8 >/dev/null
  cat >> "$dir/postgresql.conf" <<EOF
port = $port
listen_addresses = '127.0.0.1'
unix_socket_directories = '$BASE/sock'
max_connections = 40
EOF
  pg_ctl -D "$dir" -l "$BASE/$name.log" -w start
  psql -h 127.0.0.1 -p "$port" -U postgres -d postgres -v ON_ERROR_STOP=1 <<SQL
CREATE ROLE app LOGIN PASSWORD '$APP_PASS';
CREATE DATABASE appdb OWNER app;
SQL
  psql -h 127.0.0.1 -p "$port" -U postgres -d "$APP_DB" -v ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE, CREATE ON SCHEMA public TO app;
CREATE TABLE IF NOT EXISTS demo_records (
    id BIGSERIAL PRIMARY KEY,
    content TEXT NOT NULL,
    written_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
GRANT SELECT, INSERT ON demo_records TO app;
GRANT USAGE, SELECT, UPDATE ON SEQUENCE demo_records_id_seq TO app;
SQL
  echo "$name ready on 127.0.0.1:$port"
}

start_node a "$A_PORT"
start_node b "$B_PORT"
echo "pool-test cluster ready A=$A_PORT B=$B_PORT"
