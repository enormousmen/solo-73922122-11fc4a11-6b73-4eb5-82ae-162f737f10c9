"""FastAPI 入口：状态/记录接口、切换受理、回放控制和演示页面。"""
from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from .config import Settings
from .database import PgClusterAdapter
from .pool import PoolError, QuerySlotsFull
from .state import PHASE_NORMAL, StateStore, SwitchError
from .switcher import Switcher

logger = logging.getLogger("switch-demo")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


class RecordIn(BaseModel):
    content: str = Field(min_length=1, max_length=500)


class SwitchIn(BaseModel):
    target: Optional[str] = None
    timeout: Optional[float] = Field(default=None, ge=1.0, le=600.0)


class ReplayIn(BaseModel):
    node: Optional[str] = None


def _pool_stats(adapter: object) -> Optional[dict]:
    """真实 PgClusterAdapter 提供连接池统计；测试用假适配器可能没有。"""
    getter = getattr(adapter, "pool_stats", None)
    if callable(getter):
        try:
            return getter()
        except Exception:
            logger.exception("读取连接池统计失败")
    return None


def _make_lifespan(settings: Settings, store: StateStore,
                   adapter: PgClusterAdapter, switcher: Switcher,
                   wake: threading.Event):
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # 1. 以数据库实际角色为准核对状态（覆盖“提升后、更新目标前进程退出”）。
        try:
            switcher.reconcile_on_startup()
        except Exception as exc:
            logger.exception("启动核对失败：%r", exc)
        # 2. 等主库可达后建表（DDL 经流复制到备库）。
        for attempt in range(60):
            try:
                adapter.ensure_schema()
                break
            except Exception as exc:
                logger.info("等待主库就绪以建表（%s/60）：%r", attempt + 1, exc)
                wake.wait(2.0)

        def worker() -> None:
            # 用 Event 等待而不是 time.sleep：切换受理、回放恢复后可立即唤醒推进。
            while True:
                try:
                    state = store.load()
                    if state.phase != PHASE_NORMAL:
                        switcher.run_once()
                except Exception as exc:
                    logger.exception("切换工作线程出错：%r", exc)
                wake.wait(timeout=max(0.5, settings.poll_interval))
                wake.clear()

        if settings.background_worker:
            thread = threading.Thread(target=worker, name="switch-worker", daemon=True)
            thread.start()
        logger.info("应用启动完成，当前状态：%s", store.load().public_view())
        yield
        # 关闭连接池中的空闲应用连接；使用中的随进程退出回收。
        try:
            pool = getattr(adapter, "pool", None)
            if pool is not None:
                pool.close_all_idle()
        except Exception:
            logger.exception("关闭空闲应用连接时出错")

    return lifespan


def create_app(
    settings: Optional[Settings] = None,
    adapter: Optional[PgClusterAdapter] = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    store = StateStore(settings.state_file)
    adapter = adapter or PgClusterAdapter(settings)
    switcher = Switcher(
        store,
        adapter,
        poll_interval=settings.poll_interval,
        promote_wait_seconds=settings.promote_wait_seconds,
    )

    wake = threading.Event()
    app = FastAPI(title="PostgreSQL 主备切换演示", lifespan=_make_lifespan(settings, store, adapter, switcher, wake))
    app.state.settings = settings
    app.state.store = store
    app.state.adapter = adapter
    app.state.switcher = switcher
    switch_lock = threading.Lock()

    # ---------------- 页面 ---------------- #
    @app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        html_path = Path(__file__).parent / "static" / "index.html"
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    # ---------------- 状态 ---------------- #
    @app.get("/api/status")
    def status() -> dict:
        state = store.load()
        nodes = [adapter.node_status(name) for name in ("A", "B")]
        pool_stats = _pool_stats(adapter)
        return {
            "cluster": state.public_view(),
            "nodes": nodes,
            # 连接配额/累计新建数同时放在顶层和 pool 字段，方便页面与脚本读取。
            "pool": pool_stats,
            "connections": pool_stats,
            # 顶层标量别名，便于不同脚本直接取值。
            "connections_created_total": (pool_stats or {}).get("created_total"),
            "app_connections_created_total": (pool_stats or {}).get("created_total"),
        }

    @app.get("/api/pool/stats")
    @app.get("/api/pool")
    def pool_stats_endpoint() -> dict:
        stats = _pool_stats(adapter)
        if stats is None:
            return {"pooled": False, "message": "当前适配器未提供连接池统计"}
        return stats

    # ---------------- 示例记录 ---------------- #
    @app.post("/api/records", status_code=201)
    def create_record(payload: RecordIn) -> dict:
        state = store.load()
        if state.phase != PHASE_NORMAL:
            # 切换受理后新写入一律提示稍后重试；旧主也已被置只读做双保险。
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "SWITCH_IN_PROGRESS",
                    "message": "主备切换进行中，写入已暂停，请稍后重试",
                    "phase": state.phase,
                },
                headers={"Retry-After": "5"},
            )
        try:
            return adapter.insert_record(state.leader, payload.content)
        except Exception as exc:
            # SQLSTATE 25006 = read_only_sql_transaction，数据库层围栏生效。
            sqlstate = getattr(exc, "sqlstate", None)
            text = str(exc).strip()
            if sqlstate == "25006" or "read-only" in text or "read only" in text:
                raise HTTPException(
                    status_code=503,
                    detail={
                        "error": "LEADER_READ_ONLY",
                        "message": "当前主库处于只读（切换中），请稍后重试",
                    },
                    headers={"Retry-After": "5"},
                )
            logger.exception("写入失败")
            raise HTTPException(status_code=502, detail={"error": "DB_ERROR", "message": text})

    @app.get("/api/records")
    def get_records(
        node: Optional[str] = None,
        limit: int = 50,
        sleep: Optional[float] = None,
        delay: Optional[float] = None,
    ) -> dict:
        state = store.load()
        target = node or state.leader
        if target not in ("A", "B"):
            raise HTTPException(400, detail={"error": "BAD_NODE", "message": "node 只能是 A 或 B"})
        # sleep/delay 仅用于自测“3 个查询名额被慢查询占满”，普通查询不传。
        hold = sleep if sleep is not None else delay
        hold = min(max(0.0, float(hold or 0.0)), 120.0)
        try:
            # 仅在自测慢查询时传 hold_seconds，保持对旧适配器签名的兼容。
            if hold > 0:
                rows = adapter.list_records(
                    target, limit=min(max(1, limit), 200), hold_seconds=hold
                )
            else:
                rows = adapter.list_records(target, limit=min(max(1, limit), 200))
        except QuerySlotsFull as exc:
            # 3 个名额都已借出或正在建连：不排队，按平台重试约定返回 503。
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "QUERY_SLOTS_FULL",
                    "message": "查询名额已满（A/B 共享 3 个，均在查询或建连中），请稍后重试",
                    "retryable": True,
                    "pool": exc.stats,
                },
                headers={"Retry-After": "2"},
            )
        except PoolError as exc:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "DB_CAPACITY",
                    "message": f"数据库连接繁忙，请稍后重试：{exc}",
                    "retryable": True,
                },
                headers={"Retry-After": "2"},
            )
        except Exception as exc:
            raise HTTPException(502, detail={"error": "DB_ERROR", "message": str(exc).strip()})
        return {"node": target, "count": len(rows), "records": rows}

    # ---------------- 自测/演示：主动占用查询名额 ---------------- #
    @app.get("/api/diag/slow-query")
    def diag_slow_query(node: str = "A", seconds: float = 5.0) -> dict:
        if node not in ("A", "B"):
            raise HTTPException(400, detail={"error": "BAD_NODE", "message": "node 只能是 A 或 B"})
        seconds = min(max(0.0, seconds), 120.0)
        hold = getattr(adapter, "hold_query_slot", None)
        if not callable(hold):
            raise HTTPException(404, detail={"error": "NOT_SUPPORTED",
                                             "message": "当前适配器不支持慢查询钩子"})
        try:
            return hold(node, seconds)
        except QuerySlotsFull as exc:
            raise HTTPException(
                status_code=503,
                detail={"error": "QUERY_SLOTS_FULL",
                        "message": "查询名额已满，请稍后重试", "pool": exc.stats},
                headers={"Retry-After": "2"},
            )
        except Exception as exc:
            raise HTTPException(502, detail={"error": "DB_ERROR", "message": str(exc).strip()})

    # ---------------- 单向切换 ---------------- #
    @app.post("/api/switch")
    def start_switch(payload: SwitchIn) -> dict:
        with switch_lock:
            state = store.load()
            if state.phase != PHASE_NORMAL:
                raise HTTPException(
                    409,
                    detail={
                        "error": "SWITCH_IN_PROGRESS",
                        "message": f"已有切换进行中（{state.phase}）",
                    },
                )
            target = payload.target or ("B" if state.leader == "A" else "A")
            if target not in ("A", "B"):
                raise HTTPException(400, detail={"error": "BAD_NODE", "message": "target 只能是 A 或 B"})
            timeout = payload.timeout or settings.switch_timeout
            try:
                new_state = switcher.start_switch(target, timeout)
            except SwitchError as exc:
                raise HTTPException(409, detail={"error": "SWITCH_REJECTED", "message": str(exc)})
            wake.set()
            return {
                "accepted": True,
                "message": "切换已受理：新写入请稍后重试，旧主已置只读，等待备库回放后提升",
                "switch": new_state.public_view(),
            }

    # ---------------- 回放暂停/恢复（演示用） ---------------- #
    @app.post("/api/replay/pause")
    def pause_replay(payload: ReplayIn) -> dict:
        node = payload.node or "B"
        try:
            adapter.pause_replay(node)
        except SwitchError as exc:
            raise HTTPException(409, detail={"error": "NOT_STANDBY", "message": str(exc)})
        wake.set()
        return {"node": node, "replay_paused": True}

    @app.post("/api/replay/resume")
    def resume_replay(payload: ReplayIn) -> dict:
        node = payload.node or "B"
        try:
            adapter.resume_replay(node)
        except SwitchError as exc:
            raise HTTPException(409, detail={"error": "NOT_STANDBY", "message": str(exc)})
        wake.set()
        return {"node": node, "replay_paused": False}

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.getenv("WEB_PORT", "8000")),
    )
