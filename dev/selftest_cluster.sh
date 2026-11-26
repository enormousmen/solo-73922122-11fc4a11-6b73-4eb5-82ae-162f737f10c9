#!/usr/bin/env bash
# 本机自测用：起两个真实 PostgreSQL 15 实例，A 为主、B 以「归档日志传送」
# 方式处于 recovery（沙箱禁止 kill 信号，流式 walreceiver / pg_ctl stop /
# pg_reload_conf 都不可用，归档恢复只靠 restore_command 轮询，可绕过限制）。
#
# 用法: bash dev/selftest_cluster.sh up
#       bash dev/selftest_cluster.sh ps   # 打印端口/目录
set -euo pipefail

PGROOT="${PGROOT:-/workspace/.local-pg/pgroot}"
PGBIN="$PGROOT/usr/lib/postgresql/15/bin"
export LD_LIBRARY_PATH="$PGROOT/usr/lib/x86_64-linux-gnu"
export PATH="$PGBIN:$PATH"

BASE="${SELFTEST_BASE:-/workspace/pgtest}"
A_PORT="${A_PORT:-55460}"
B_PORT="${B_PORT:-55461}"
APP_USER=app
APP_PASS=apppass
APP_DB=appdb

mkdir -p "$BASE"
chmod 700 "$BASE" 2>/dev/null || true

up() {
  rm -rf "$BASE/a" "$BASE/b" "$BASE/walarchive"
  mkdir -p "$BASE/walarchive" "$BASE/sock"

  initdb -D "$BASE/a" -U postgres --auth=trust --no-locale --encoding=UTF8 >/dev/null
  cat >> "$BASE/a/postgresql.conf" <<EOF
port = $A_PORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$BASE/sock'
wal_level = replica
max_wal_senders = 5
hot_standby = on
archive_mode = on
archive_command = 'cp %p $BASE/walarchive/%f'
archive_timeout = 2
wal_keep_size = 64MB
wal_retrieve_retry_interval = 500ms
promote_trigger_file = '$BASE/promote_b'
EOF
  pg_ctl -D "$BASE/a" -l "$BASE/a.log" -w start
  psql -h 127.0.0.1 -p "$A_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 <<SQL
CREATE ROLE app LOGIN PASSWORD '$APP_PASS';
CREATE DATABASE appdb OWNER app;
SQL
  psql -h 127.0.0.1 -p "$A_PORT" -U postgres -d "$APP_DB" -v ON_ERROR_STOP=1 <<SQL
GRANT USAGE, CREATE ON SCHEMA public TO app;
SQL

  # 切几个 WAL 段并等待归档，给热拷贝备库准备连续 WAL。
  psql -h 127.0.0.1 -p "$A_PORT" -U postgres -d appdb -tAc "SELECT pg_switch_wal()" >/dev/null || true
  sleep 3

  # 运行中热拷贝 + 崩溃恢复（与 dev/local_cluster.sh 同一兜底思路）。
  cp -a "$BASE/a" "$BASE/b"
  rm -f "$BASE/b/postmaster.pid"
  touch "$BASE/b/standby.signal"
  cat > "$BASE/b/postgresql.auto.conf" <<EOF
restore_command = 'cp $BASE/walarchive/%f %p'
wal_retrieve_retry_interval = 500ms
promote_trigger_file = '$BASE/promote_b'
EOF
  cat >> "$BASE/b/postgresql.conf" <<EOF
port = $B_PORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$BASE/sock'
EOF
  pg_ctl -D "$BASE/b" -l "$BASE/b.log" -w start || {
    echo "B pg_ctl -w 超时，继续等待 recovery..." >&2; }

  for i in $(seq 1 40); do
    r=$(psql -h 127.0.0.1 -p "$B_PORT" -U postgres -d appdb -tAc \
      "SELECT pg_is_in_recovery()" 2>/dev/null || echo "")
    [ "$r" = "t" ] && { echo "B 已进入归档恢复 standby (port $B_PORT)"; break; }
    sleep 0.5
  done

  # 在 A 建表演进一些 WAL，并推动归档。
  PGPASSWORD="$APP_PASS" psql -h 127.0.0.1 -p "$A_PORT" -U app -d appdb -v ON_ERROR_STOP=1 <<SQL
CREATE TABLE IF NOT EXISTS demo_records (
    id BIGSERIAL PRIMARY KEY,
    content TEXT NOT NULL,
    written_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
GRANT SELECT, INSERT ON demo_records TO app;
GRANT USAGE, ALL ON SEQUENCE demo_records_id_seq TO app;
INSERT INTO demo_records(content) VALUES ('seed-on-A');
SQL
  psql -h 127.0.0.1 -p "$A_PORT" -U postgres -d appdb -tAc "SELECT pg_switch_wal()" >/dev/null || true

  for i in $(seq 1 30); do
    c=$(psql -h 127.0.0.1 -p "$B_PORT" -U postgres -d appdb -tAc \
      "SELECT count(*) FROM demo_records" 2>/dev/null || echo "")
    [ "$c" = "1" ] && { echo "B 已回放种子记录，归档日志传送正常"; break; }
    sleep 0.5
  done
  echo "cluster ready: A=127.0.0.1:$A_PORT B=127.0.0.1:$B_PORT"
}

case "${1:-up}" in
  up) up ;;
  ps) echo "A=127.0.0.1:$A_PORT B=127.0.0.1:$B_PORT base=$BASE" ;;
  *) echo "usage: $0 up" >&2; exit 2 ;;
esac
