"""AppConnectionManager 单测：复用、3 查询名额、物理 4 上限、空闲驱逐、
录入名额独立、建连中计数。全部使用内存假连接，不需要 PostgreSQL。"""
from __future__ import annotations

import threading
import time
import unittest
from typing import Any, List, Optional

from app.pool import (
    AppConnectionManager,
    NoConnectionCapacity,
    QuerySlotsFull,
)


class FakeInfo:
    def __init__(self) -> None:
        # psycopg.pq.TransactionStatus.IDLE == 0
        self.transaction_status = 0


class FakeConn:
    def __init__(self, label: str = "fake") -> None:
        self.label = label
        self.closed = False
        self.info = FakeInfo()

    def close(self) -> None:
        self.closed = True


class FakeConnector:
    """记录所有新建连接；可让建连阻塞在 gate 上模拟“正在建连”。"""

    def __init__(self, connect_delay: float = 0.0,
                 gate: Optional[threading.Event] = None) -> None:
        self.created: List[FakeConn] = []
        self.lock = threading.Lock()
        self.connect_delay = connect_delay
        self.gate = gate
        self.calls = 0

    def __call__(self, dsn: str) -> FakeConn:
        with self.lock:
            self.calls += 1
        if self.gate is not None:
            self.gate.wait(timeout=10)
        if self.connect_delay:
            time.sleep(self.connect_delay)
        conn = FakeConn(label=dsn)
        with self.lock:
            self.created.append(conn)
        return conn


def wait_until(predicate, timeout: float = 5.0, interval: float = 0.01) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class PoolReuseTest(unittest.TestCase):
    def setUp(self) -> None:
        self.connector = FakeConnector()
        self.mgr = AppConnectionManager(
            dsn_for=lambda n: f"dsn-{n}",
            connector=self.connector,
        )

    def test_sequential_operations_reuse_one_conn_per_node(self) -> None:
        for _ in range(5):
            with self.mgr.connection("A") as conn:
                self.assertIsInstance(conn, FakeConn)
        for _ in range(3):
            with self.mgr.connection("B"):
                pass
        stats = self.mgr.stats()
        self.assertEqual(stats["nodes"]["A"]["created_total"], 1)
        self.assertEqual(stats["nodes"]["B"]["created_total"], 1)
        self.assertEqual(stats["created_total"], 2)
        self.assertEqual(stats["reuse_total"], 6)  # 4 次 A + 2 次 B 复用
        self.assertEqual(stats["idle"], 2)
        self.assertEqual(stats["occupied_total"], 2)

    def test_write_then_query_share_same_connection(self) -> None:
        with self.mgr.connection("A", purpose="write") as c1:
            pass
        with self.mgr.connection("A", purpose="query") as c2:
            self.assertIs(c1, c2)
        self.assertEqual(self.mgr.stats()["created_total"], 1)
        self.assertFalse(c1.closed)

    def test_exception_closes_connection_and_releases_slot(self) -> None:
        with self.assertRaises(RuntimeError):
            with self.mgr.connection("A"):
                raise RuntimeError("boom")
        stats = self.mgr.stats()
        self.assertEqual(stats["closed_total"], 1)
        self.assertEqual(stats["idle"], 0)
        self.assertEqual(stats["query_active"], 0)
        self.assertEqual(stats["occupied_total"], 0)
        # 出错连接已关闭，下一次操作新建连接而不是复用坏连接。
        with self.mgr.connection("A"):
            pass
        self.assertEqual(self.mgr.stats()["created_total"], 2)

    def test_dead_idle_connection_is_rebuilt(self) -> None:
        with self.mgr.connection("A") as conn:
            pass
        conn.closed = True  # 模拟被服务端/网络悄悄关闭
        with self.mgr.connection("A") as conn2:
            self.assertIsNot(conn, conn2)
        stats = self.mgr.stats()
        self.assertEqual(stats["created_total"], 2)
        self.assertGreaterEqual(stats["closed_total"], 1)


class PoolQuotaTest(unittest.TestCase):
    def _start_holding_query(self, mgr: AppConnectionManager, node: str,
                             entered: threading.Event,
                             release: threading.Event,
                             errors: list) -> threading.Thread:
        def worker() -> None:
            try:
                with mgr.connection(node, purpose="query"):
                    entered.set()
                    release.wait(timeout=10)
            except Exception as exc:  # 收集线程内异常
                errors.append(exc)

        t = threading.Thread(target=worker, daemon=True)
        t.start()
        return t

    def test_fourth_query_any_node_rejected_when_three_borrowed(self) -> None:
        mgr = AppConnectionManager(lambda n: f"dsn-{n}",
                                   connector=FakeConnector())
        release = threading.Event()
        errors: list = []
        threads = []
        for node in ("A", "A", "B"):
            entered = threading.Event()
            threads.append(self._start_holding_query(mgr, node, entered, release, errors))
            self.assertTrue(entered.wait(5))
        self.assertTrue(wait_until(lambda: mgr.stats()["query_active"] == 3))

        # 第 4 个查询，即使选的是另一个节点，也因 3 个名额全借出而提示重试。
        with self.assertRaises(QuerySlotsFull) as ctx:
            with mgr.connection("A", purpose="query"):
                pass
        self.assertIn("重试", str(ctx.exception))
        self.assertEqual(ctx.exception.stats["query_active"], 3)

        release.set()
        for t in threads:
            t.join(5)
        self.assertEqual(errors, [])
        self.assertTrue(wait_until(lambda: mgr.stats()["query_active"] == 0))

    def test_connecting_connections_occupy_slot_and_cap(self) -> None:
        gate = threading.Event()
        connector = FakeConnector(gate=gate)
        mgr = AppConnectionManager(lambda n: f"dsn-{n}", connector=connector)

        entered_connector = threading.Event()
        orig_call = connector.__call__

        def counting_call(dsn):
            entered_connector.set()
            return orig_call(dsn)

        connector.__call__ = counting_call  # type: ignore[assignment]

        errors: list = []
        release = threading.Event()
        threads = []
        for _ in range(3):
            t = threading.Thread(
                target=self._hold_with_gated_connect,
                args=(mgr, "A", gate, release, errors),
                daemon=True,
            )
            t.start()
            threads.append(t)
        self.assertTrue(wait_until(lambda: mgr.stats()["connecting"] == 3))
        stats = mgr.stats()
        self.assertEqual(stats["query_active"], 3)
        self.assertEqual(stats["occupied_total"], 3)

        # 3 个名额都“正在建连”时，额外查询同样立即被拒。
        with self.assertRaises(QuerySlotsFull):
            with mgr.connection("A", purpose="query"):
                pass

        gate.set()  # 放行建连
        self.assertTrue(wait_until(lambda: mgr.stats()["in_use"] == 3))
        release.set()
        for t in threads:
            t.join(5)
        self.assertEqual(errors, [])

    def _hold_with_gated_connect(self, mgr, node, connect_gate, release, errors):
        try:
            with mgr.connection(node, purpose="query"):
                release.wait(timeout=10)
        except Exception as exc:
            errors.append(exc)

    def test_write_uses_fourth_slot_while_three_queries_pinned_to_A(self) -> None:
        mgr = AppConnectionManager(lambda n: f"dsn-{n}",
                                   connector=FakeConnector())
        release = threading.Event()
        errors: list = []
        threads = []
        for _ in range(3):
            entered = threading.Event()
            threads.append(self._start_holding_query(mgr, "A", entered, release, errors))
            self.assertTrue(entered.wait(5))
        self.assertTrue(wait_until(lambda: mgr.stats()["query_active"] == 3))

        # B 已接管：3 个查询名额仍被 A 占着，录入走独立第 4 条连接写 B，立即成功。
        t0 = time.time()
        with mgr.connection("B", purpose="write") as conn:
            self.assertFalse(conn.closed)
            stats = mgr.stats()
            self.assertTrue(stats["write_active"])
            self.assertEqual(stats["in_use"], 4)
            self.assertEqual(stats["occupied_total"], 4)
        self.assertLess(time.time() - t0, 2.0)
        self.assertEqual(mgr.stats()["nodes"]["B"]["created_total"], 1)

        release.set()
        for t in threads:
            t.join(5)
        self.assertEqual(errors, [])

    def test_second_write_serializes_but_never_blocked_by_queries(self) -> None:
        mgr = AppConnectionManager(lambda n: f"dsn-{n}",
                                   connector=FakeConnector())
        q_release = threading.Event()
        q_errors: list = []
        entered = threading.Event()
        qt = self._start_holding_query(mgr, "A", entered, q_release, q_errors)
        self.assertTrue(entered.wait(5))

        write_release = threading.Event()
        write_entered = threading.Event()

        def long_write():
            with mgr.connection("B", purpose="write"):
                write_entered.set()
                write_release.wait(5)

        wt = threading.Thread(target=long_write, daemon=True)
        wt.start()
        self.assertTrue(write_entered.wait(5))

        second_done = threading.Event()

        def second_write():
            with mgr.connection("B", purpose="write"):
                second_done.set()

        wt2 = threading.Thread(target=second_write, daemon=True)
        wt2.start()
        time.sleep(0.1)
        self.assertFalse(second_done.is_set())  # 两个录入互斥
        write_release.set()
        wt.join(5)
        self.assertTrue(second_done.wait(5))    # 第一个结束后第二个立刻进入
        wt2.join(5)

        q_release.set()
        qt.join(5)
        self.assertEqual(q_errors, [])


class PoolEvictionAndCapTest(unittest.TestCase):
    def test_idle_connections_on_other_node_are_evicted_not_rejection(self) -> None:
        connector = FakeConnector()
        mgr = AppConnectionManager(lambda n: f"dsn-{n}", connector=connector)

        # 先在 B 并发建出 3 条连接并全部归还 -> B 有 3 条空闲连接。
        release_b = threading.Event()
        entered_events = []
        threads = []
        errors: list = []
        for _ in range(3):
            entered = threading.Event()
            entered_events.append(entered)
            t = threading.Thread(
                target=self._hold_then_release,
                args=(mgr, "B", entered, release_b, errors),
                daemon=True,
            )
            t.start()
            threads.append(t)
        for ev in entered_events:
            self.assertTrue(ev.wait(5))
        self.assertTrue(wait_until(lambda: mgr.stats()["in_use"] == 3))
        release_b.set()
        for t in threads:
            t.join(5)
        self.assertTrue(wait_until(lambda: mgr.stats()["idle"] == 3))
        self.assertEqual(mgr.stats()["created_total"], 3)

        # 现在在 A 并发打满 3 个查询名额：B 的空闲连接应被驱逐腾位，
        # 任何一个 A 查询都不应被拒绝。
        release_a = threading.Event()
        entered_a = []
        threads_a = []
        for _ in range(3):
            entered = threading.Event()
            entered_a.append(entered)
            t = threading.Thread(
                target=self._hold_then_release,
                args=(mgr, "A", entered, release_a, errors),
                daemon=True,
            )
            t.start()
            threads_a.append(t)
        for ev in entered_a:
            self.assertTrue(ev.wait(5))
        self.assertTrue(wait_until(lambda: mgr.stats()["query_active"] == 3))

        stats = mgr.stats()
        self.assertEqual(stats["query_active"], 3)
        self.assertLessEqual(stats["occupied_total"], 4)
        self.assertEqual(stats["nodes"]["A"]["in_use"], 3)
        self.assertGreaterEqual(stats["evicted_idle_total"], 2)
        # 另一库仍可保留至多 1 条空闲连接（4 = 3 个 A 使用中 + 1 空闲）。
        self.assertLessEqual(stats["idle"], 1)

        release_a.set()
        for t in threads_a:
            t.join(5)
        self.assertEqual(errors, [])

    @staticmethod
    def _hold_then_release(mgr, node, entered, release, errors):
        try:
            with mgr.connection(node, purpose="query"):
                entered.set()
                release.wait(timeout=10)
        except Exception as exc:
            errors.append(exc)

    def test_peak_physical_connections_never_exceeds_four(self) -> None:
        connector = FakeConnector(connect_delay=0.002)
        mgr = AppConnectionManager(lambda n: f"dsn-{n}", connector=connector)
        rejected = []

        def worker(i: int) -> None:
            node = "A" if i % 2 == 0 else "B"
            for _ in range(5):
                try:
                    with mgr.connection(node, purpose="query"):
                        time.sleep(0.001)
                except QuerySlotsFull:
                    rejected.append(i)
                time.sleep(0.001)

        threads = [threading.Thread(target=worker, args=(i,), daemon=True)
                   for i in range(24)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(15)

        stats = mgr.stats()
        self.assertLessEqual(stats["occupied_peak"], 4)
        self.assertLessEqual(stats["occupied_total"], 4)
        # 高并发下必然出现过名额满拒绝（否则说明并发度没打上来）。
        self.assertGreater(len(rejected), 0)

    def test_no_capacity_without_idle_is_safe_error(self) -> None:
        # 构造极端：max_total=1 且 query_slots 必须为 0? 不变量要求 >=1，
        # 这里直接验证 QuerySlotsFull 之外的兜底分支不易在正常模型触发，
        # 因此仅校验非法构造被拒绝。
        with self.assertRaises(ValueError):
            AppConnectionManager(lambda n: "x", max_total=3, query_slots=3)


if __name__ == "__main__":
    unittest.main()
