"""连接配额在 Web/HTTP 层的行为：503 提示重试、指标接口、sleep 参数透传。"""
from __future__ import annotations

import os
import tempfile
import unittest

from fastapi.testclient import TestClient

from app.config import NodeConfig, Settings
from app.main import create_app
from app.pool import QuerySlotsFull


class PoolFakeAdapter:
    """最小适配器：只实现 lifespan/状态/记录接口需要的方法。"""

    def __init__(self) -> None:
        self.stats = {
            "created_total": 7,
            "query_slots": 3,
            "max_total": 4,
            "query_active": 0,
        }
        self.raise_slots_full = False
        self.last_hold = None

    # --- lifespan / switcher 启动核对 ---
    def is_in_recovery(self, node: str) -> bool:
        return node == "B"

    def is_fenced_readonly(self, node: str) -> bool:
        return False

    def ensure_schema(self) -> None:
        return None

    def node_status(self, node: str) -> dict:
        return {"name": node, "reachable": True, "role": "primary" if node == "A" else "standby"}

    # --- 记录 ---
    def insert_record(self, node: str, content: str) -> dict:
        return {"id": 1, "content": content, "written_by": f"node-{node}",
                "created_at": "2026-01-01T00:00:00+00:00", "node": node}

    def list_records(self, node: str, limit: int = 50, hold_seconds: float = 0.0):
        self.last_hold = hold_seconds
        if self.raise_slots_full:
            raise QuerySlotsFull("查询名额已满：3 个名额都已借出或正在建连，请稍后重试",
                                 stats=self.stats)
        return []

    def hold_query_slot(self, node: str, seconds: float) -> dict:
        self.last_hold = seconds
        if self.raise_slots_full:
            raise QuerySlotsFull("查询名额已满，请稍后重试", stats=self.stats)
        return {"node": node, "held_seconds": seconds, "elapsed": seconds}

    def pool_stats(self) -> dict:
        return dict(self.stats)


class PoolWebTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.adapter = PoolFakeAdapter()
        settings = Settings(
            node_a=NodeConfig("A", "ahost", 5432, "u", "p", "db", "admin", "apass"),
            node_b=NodeConfig("B", "bhost", 5432, "u", "p", "db", "admin", "apass"),
            state_file=os.path.join(self.tmp.name, "switch.json"),
            switch_timeout=5.0,
            poll_interval=1.0,
            promote_wait_seconds=5,
            background_worker=False,
        )
        self.app = create_app(settings, self.adapter)
        self.client = TestClient(self.app)
        self.client.__enter__()

    def tearDown(self) -> None:
        self.client.__exit__(None, None, None)
        self.tmp.cleanup()

    def test_status_includes_pool_stats(self) -> None:
        r = self.client.get("/api/status")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["pool"]["created_total"], 7)
        self.assertEqual(r.json()["connections"]["created_total"], 7)

    def test_pool_stats_endpoint(self) -> None:
        r = self.client.get("/api/pool/stats")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["max_total"], 4)
        # 别名路径同样可用
        self.assertEqual(self.client.get("/api/pool").status_code, 200)

    def test_query_slots_full_returns_503_with_retry_hint(self) -> None:
        self.adapter.raise_slots_full = True
        r = self.client.get("/api/records?node=A")
        self.assertEqual(r.status_code, 503)
        self.assertEqual(r.headers.get("retry-after"), "2")
        detail = r.json()["detail"]
        self.assertEqual(detail["error"], "QUERY_SLOTS_FULL")
        self.assertIn("重试", detail["message"])
        self.assertTrue(detail["retryable"])

    def test_sleep_param_passed_as_hold_seconds(self) -> None:
        r = self.client.get("/api/records?node=A&sleep=3")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(self.adapter.last_hold, 3.0)

    def test_diag_slow_query_endpoint(self) -> None:
        r = self.client.get("/api/diag/slow-query?node=B&seconds=2")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["node"], "B")
        self.assertEqual(self.adapter.last_hold, 2.0)

    def test_diag_slow_query_full_maps_503(self) -> None:
        self.adapter.raise_slots_full = True
        r = self.client.get("/api/diag/slow-query?node=A&seconds=1")
        self.assertEqual(r.status_code, 503)
        self.assertEqual(r.json()["detail"]["error"], "QUERY_SLOTS_FULL")

    def test_page_shows_created_counter(self) -> None:
        html = self.client.get("/").text
        self.assertIn("应用连接累计新建数", html)
        self.assertIn('id="conn-created-total"', html)


if __name__ == "__main__":
    unittest.main()
