#!/usr/bin/env bash
# 信号受限沙箱里替代 archiver/walreceiver：周期性切换 A 的 WAL，
# 并把 A pg_wal 中“非当前段”的完整 WAL 拷到归档目录供 B restore。
set -u
PGBIN=/workspace/.local-pg/pgroot/usr/lib/postgresql/15/bin
export LD_LIBRARY_PATH=/workspace/.local-pg/pgroot/usr/lib/x86_64-linux-gnu
A_PORT="${A_PORT:-55460}"
A_WAL=/workspace/pgtest/a/pg_wal
ARC=/workspace/pgtest/walarchive

for _ in $(seq 1 3600); do
  "$PGBIN/psql" -h 127.0.0.1 -p "$A_PORT" -U postgres -d appdb -tAc "SELECT pg_switch_wal()" >/dev/null 2>&1 || true
  current=$(ls -t "$A_WAL"/00000001* 2>/dev/null | grep -v archive_status | head -1 || true)
  for f in "$A_WAL"/00000001*; do
    [ -f "$f" ] || continue
    case "$f" in *.history|*.backup) continue;; esac
    [ "$f" = "$current" ] && continue
    bn=$(basename "$f")
    if [ ! -f "$ARC/$bn" ]; then cp "$f" "$ARC/$bn" 2>/dev/null || true; fi
  done
  sleep 1
done
