#!/usr/bin/env python3
"""对真实运行的 web 服务 + 两个真实 PostgreSQL 做连接管理自测。

覆盖：
1. 录入/查询连接复用（累计新建数不随操作数增长）
2. 3 个查询名额：占满后额外查询 503 提示重试；“正在建连”由单测覆盖
3. 另一库空闲连接被驱逐腾位，不造成满额拒绝
4. B 接管后 3 个查询仍被 A 占着时，录入立即写 B，不等查询
5. 切换期间写入 503 + Retry-After
6. PG 侧 pg_stat_activity 中 app 连接总数始终 <= 4

用法: BASE_URL=http://127.0.0.1:8011 \
      STATE_FILE=/workspace/pgpool/switch.json \
      A_PORT=55480 B_PORT=55481 \
      python3 dev/selftest_http.py
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import psycopg

from app.state import StateStore

BASE = os.getenv("BASE_URL", "http://127.0.0.1:8011")
STATE_FILE = os.getenv("STATE_FILE", "/workspace/pgpool/switch.json")
A_PORT = int(os.getenv("A_PORT", "55480"))
B_PORT = int(os.getenv("B_PORT", "55481"))

_passed = 0
_failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global _passed
    if cond:
        _passed += 1
        print(f"  PASS  {name}")
    else:
        _failures.append(f"{name} :: {detail}")
        print(f"  FAIL  {name}  {detail}")


def request(method: str, path: str, body: dict | None = None,
            timeout: float = 30.0):
    url = BASE + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        payload = json.loads(exc.read() or b"{}")
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, payload


def stats() -> dict:
    _, _, data = request("GET", "/api/pool/stats")
    return data


def wait_stat(pred, timeout=8.0) -> dict:
    deadline = time.time() + timeout
    s = stats()
    while time.time() < deadline:
        s = stats()
        if pred(s):
            return s
        time.sleep(0.1)
    return s


def pg_app_conns() -> dict[str, int]:
    """直接查两个 PG 实例上 usename=app 的真实连接数（PG 侧交叉核对）。"""
    out = {}
    for node, port in (("A", A_PORT), ("B", B_PORT)):
        with psycopg.connect(
            f"host=127.0.0.1 port={port} user=postgres dbname=appdb",
            connect_timeout=5,
        ) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE usename='app' AND backend_type='client backend'"
            )
            out[node] = int(cur.fetchone()[0])
    out["total"] = out["A"] + out["B"]
    return out


def fire_slow(node: str, seconds: float):
    return request("GET", f"/api/diag/slow-query?node={node}&seconds={seconds}")


def set_leader(leader: str) -> None:
    store = StateStore(STATE_FILE)
    state = store.load()
    state.leader = leader
    state.phase = "NORMAL"
    state.target = None
    state.target_lsn = None
    state.deadline = None
    store.save(state)


def main() -> int:
    print("== 1. 录入连接复用：5 次写入只新建 1 条 A 连接 ==")
    for i in range(5):
        code, _, body = request("POST", "/api/records", {"content": f"reuse-write-{i}"})
        check(f"写入 {i+1} 返回 201/node=A", code == 201 and body.get("node") == "A",
              f"code={code} body={body}")
    s = stats()
    check("A 累计新建=1（写连接被复用）", s["nodes"]["A"]["created_total"] == 1, str(s["nodes"]["A"]))
    check("created_total=1", s["created_total"] == 1, str(s["created_total"]))

    print("== 2. 查询复用：5 次 A 查询复用同一连接，3 次 B 查询只建 1 条 B ==")
    for _ in range(5):
        code, _, _ = request("GET", "/api/records?node=A")
        check("A 查询 200", code == 200, f"code={code}")
    for _ in range(3):
        code, _, _ = request("GET", "/api/records?node=B")
        check("B 查询 200", code == 200, f"code={code}")
    s = stats()
    check("A 仍只新建 1 条（写/查共享复用）", s["nodes"]["A"]["created_total"] == 1,
          str(s["nodes"]["A"]))
    check("B 只新建 1 条", s["nodes"]["B"]["created_total"] == 1, str(s["nodes"]["B"]))
    check("累计新建=2", s["created_total"] == 2, str(s["created_total"]))
    check("复用命中次数 > 0", s["reuse_total"] > 0, str(s["reuse_total"]))

    print("== 3. 3 个查询名额占满后，额外查询收到 503 重试提示 ==")
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(fire_slow, "A", 6) for _ in range(3)]
        s = wait_stat(lambda x: x["query_active"] == 3 and x["in_use"] == 3)
        check("3 个慢查询均在执行（query_active=3,in_use=3）",
              s["query_active"] == 3 and s["in_use"] == 3, json.dumps(s)[:300])
        pg = pg_app_conns()
        check("PG 侧 app 连接总数 <= 4", pg["total"] <= 4, str(pg))
        check("PG 侧 A 上有 3 条 app 连接", pg["A"] >= 3, str(pg))

        t0 = time.time()
        code, headers, body = request("GET", "/api/records?node=B", timeout=10)
        elapsed = time.time() - t0
        check("第 4 个查询(选 B) 立即返回 503", code == 503 and elapsed < 2.0,
              f"code={code} elapsed={elapsed:.2f}")
        check("错误码 QUERY_SLOTS_FULL 且提示重试",
              body.get("detail", {}).get("error") == "QUERY_SLOTS_FULL"
              and "重试" in body["detail"].get("message", ""),
              json.dumps(body, ensure_ascii=False)[:300])
        check("带 Retry-After", headers.get("retry-after") == "2", str(headers.get("retry-after")))

        results = [f.result(timeout=20) for f in futs]
    check("3 个慢查询最终都 200", all(c == 200 for c, _, _ in results),
          str([c for c, _, _ in results]))
    s = wait_stat(lambda x: x["query_active"] == 0)
    code, _, _ = request("GET", "/api/records?node=A")
    check("名额释放后查询恢复 200", code == 200, f"code={code}")

    print("== 4. B 接管后，3 查询仍被 A 占用时录入立即写 B ==")
    set_leader("B")
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(fire_slow, "A", 8) for _ in range(3)]
        s = wait_stat(lambda x: x["query_active"] == 3)
        check("3 个 A 慢查询占住名额", s["query_active"] == 3, json.dumps(s)[:200])
        pg = pg_app_conns()
        check("峰值 PG app 连接总数 <= 4（3A 查询 + 录入预留）", pg["total"] <= 4, str(pg))

        t0 = time.time()
        code, _, body = request("POST", "/api/records",
                                {"content": "write-after-B-takeover"}, timeout=15)
        elapsed = time.time() - t0
        check("录入 201 且路由到 B", code == 201 and body.get("node") == "B",
              f"code={code} body={body}")
        check("录入没有等待 8s 查询（< 3s）", elapsed < 3.0, f"elapsed={elapsed:.2f}")
        s = stats()
        check("物理占用达到 4 但不超过 4", s["occupied_total"] <= 4 and s["occupied_peak"] <= 4,
              json.dumps({k: s[k] for k in ("occupied_total", "occupied_peak")}))
        pg = pg_app_conns()
        check("写入瞬间 PG app 连接总数仍 <= 4", pg["total"] <= 4, str(pg))

        # 直接连 B 核对记录确实落盘
        with psycopg.connect(
            f"host=127.0.0.1 port={B_PORT} user=postgres dbname=appdb"
        ) as conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM demo_records WHERE content='write-after-B-takeover'")
            on_b = int(cur.fetchone()[0])
        check("B 库中确实查到新记录", on_b == 1, f"on_b={on_b}")

        [f.result(timeout=20) for f in futs]

    print("== 5. 另一库的空闲连接不能造成满额拒绝（自动驱逐） ==")
    # 先在 B 并发打出 3 条连接并归还 -> B 有 3 条空闲
    with ThreadPoolExecutor(max_workers=3) as pool:
        rs = list(pool.map(lambda _: fire_slow("B", 1), range(3)))
    check("3 个 B 慢查询均成功", all(c == 200 for c, _, _ in rs), str([c for c, _, _ in rs]))
    wait_stat(lambda x: x["query_active"] == 0)
    before = stats()
    check("B 累计新建达到 3（构造出 3 条 B 连接）",
          before["nodes"]["B"]["created_total"] == 3, str(before["nodes"]["B"]))

    # 再并发 3 个 A 慢查询：必要时驱逐 B 空闲连接，3 个都必须被接受
    with ThreadPoolExecutor(max_workers=3) as pool:
        futs = [pool.submit(fire_slow, "A", 4) for _ in range(3)]
        time.sleep(1.5)
        mid = stats()
        check("A 3 查询并发期间物理占用 <= 4", mid["occupied_total"] <= 4,
              json.dumps({k: mid[k] for k in ("occupied_total", "idle", "in_use")}))
        results = [f.result(timeout=15) for f in futs]
    codes = [c for c, _, _ in results]
    after = stats()
    check("3 个 A 查询全部 200（没有因 B 空闲连接被拒）", codes == [200, 200, 200], str(codes))
    check("发生过空闲连接驱逐", after["evicted_idle_total"] > before["evicted_idle_total"],
          f"before={before['evicted_idle_total']} after={after['evicted_idle_total']}")

    print("== 6. 切换期间写入按原约定 503 + Retry-After ==")
    store = StateStore(STATE_FILE)
    st = store.load()
    store.begin_switch("A", "0/TEST", timeout=60)
    try:
        code, headers, body = request("POST", "/api/records", {"content": "during-switch"})
        check("切换中 POST /api/records -> 503", code == 503, f"code={code}")
        check("错误码 SWITCH_IN_PROGRESS",
              body.get("detail", {}).get("error") == "SWITCH_IN_PROGRESS",
              json.dumps(body, ensure_ascii=False)[:200])
        check("Retry-After: 5（原约定）", headers.get("retry-after") == "5",
              str(headers.get("retry-after")))
    finally:
        cur = store.load()
        store.mark_rollback(cur)
        cur = store.load()
        store.finalize_timeout(cur, "selftest 清理")
    code, _, body = request("POST", "/api/records", {"content": "after-switch-cleanup"})
    check("回滚收尾后写入恢复 201", code == 201, f"code={code}")

    print("== 7. 页面展示累计新建数 ==")
    html_code = 0
    html = ""
    try:
        with urllib.request.urlopen(BASE + "/", timeout=5) as resp:
            html_code = resp.status
            html = resp.read().decode()
    except urllib.error.HTTPError as exc:
        html_code = exc.code
    check("首页 200 且含连接计数面板",
          html_code == 200 and "应用连接累计新建数" in html
          and 'id="conn-created-total"' in html, f"code={html_code}")

    print()
    if _failures:
        print(f"结果：{_passed} 通过，{len(_failures)} 失败")
        for f in _failures:
            print(" -", f)
        return 1
    print(f"结果：全部 {_passed} 项断言通过 ✔")
    return 0


if __name__ == "__main__":
    sys.exit(main())
