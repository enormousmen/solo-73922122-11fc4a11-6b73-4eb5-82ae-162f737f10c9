"""应用连接复用与配额管理（检修记录的录入/查询专用）。

配额模型（与需求约定逐条对应）：

- A/B 两节点的**物理应用连接总数**硬上限 ``max_total=4``。一条连接从
  “开始建连”（调用 connector 前就预留计数）一直计入到 ``conn.close()``
  实际返回，建连中/使用中/空闲/关闭中都不会从账上消失。
- **查询名额全局 3 个，A/B 共享**：查询可以在任一库用满这 3 个名额；
  当 3 个名额都已借出或正在建连时，新查询立即抛 :class:`QuerySlotsFull`
  （Web 层转 503 提示重试），不排队等待。
- **录入名额预留 1 个**，与查询名额相互独立：即使 3 个查询名额仍被 A 库的
  慢查询占用，录入也能用第 4 条连接写当前主库 B，无须等待查询结束。
- 连接按节点缓存、用毕归还复用；物理连接达到上限时，先关闭**其他节点**
  的空闲连接腾位（LRU），因此另一库的空闲连接不会造成满额拒绝。

管理类操作（切换编排、节点状态、回放控制等）不走本管理器，仍由
``PgClusterAdapter._connect(admin=...)`` 按原方式开短连接。

本模块只依赖标准库；``connector`` 可注入，便于无数据库单测。
"""
from __future__ import annotations

import logging
import threading
import time
from collections import deque
from contextlib import contextmanager
from typing import Any, Callable, Deque, Dict, Iterator, Optional, Tuple

logger = logging.getLogger(__name__)


class PoolError(RuntimeError):
    """连接池可预期错误，Web 层按“可重试”处理。"""

    retryable = True


class QuerySlotsFull(PoolError):
    """3 个查询名额都已借出或正在建连，额外查询应提示重试。"""

    def __init__(self, message: str, stats: Optional[Dict[str, Any]] = None) -> None:
        super().__init__(message)
        self.stats = stats or {}


class NoConnectionCapacity(PoolError):
    """物理连接达上限且没有可驱逐的空闲连接。

    在“3 查询名额 + 1 录入名额”模型下正常不会发生（占满 4 条时至少有
    一条空闲连接可驱逐），保留它作为不突破硬上限的兜底。
    """


def _default_connector(dsn: str) -> Any:
    # 延迟 import：纯单测环境不必安装 psycopg。
    import psycopg

    return psycopg.connect(dsn, autocommit=True)


class _IdleEntry:
    __slots__ = ("conn", "returned_at")

    def __init__(self, conn: Any, returned_at: float) -> None:
        self.conn = conn
        self.returned_at = returned_at


class AppConnectionManager:
    """A/B 两节点共享的应用连接管理器（线程安全，单进程单例）。"""

    def __init__(
        self,
        dsn_for: Callable[[str], str],
        *,
        nodes: Tuple[str, ...] = ("A", "B"),
        max_total: int = 4,
        query_slots: int = 3,
        connector: Optional[Callable[[str], Any]] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_total < query_slots + 1:
            # 4 = 3 查询 + 1 录入预留，是本管理器的基本不变量。
            raise ValueError("max_total 必须至少为 query_slots + 1")
        self._dsn_for = dsn_for
        self._connector = connector or _default_connector
        self._clock = clock
        self.max_total = max_total
        self.query_slots = query_slots
        self.write_slots = 1

        self._lock = threading.RLock()
        # 录入名额只有 1 个：用一把门闩串行化录入，绝不与查询名额互相阻塞。
        self._write_gate = threading.Lock()

        self._idle: Dict[str, Deque[_IdleEntry]] = {n: deque() for n in nodes}
        self._node_created: Dict[str, int] = {n: 0 for n in nodes}
        self._node_closed: Dict[str, int] = {n: 0 for n in nodes}
        self._node_in_use: Dict[str, int] = {n: 0 for n in nodes}
        self._node_connecting: Dict[str, int] = {n: 0 for n in nodes}

        # 全局 gauge
        self._connecting = 0
        self._in_use = 0
        self._closing = 0
        self._query_active = 0
        self._write_active = False

        # 累计计数（进程生命周期内）
        self._created_total = 0
        self._closed_total = 0
        self._connect_errors_total = 0
        self._reuse_total = 0
        self._evicted_total = 0
        self._peak_occupied = 0

    # ------------------------------------------------------------------ #
    # 状态快照
    # ------------------------------------------------------------------ #
    def _idle_count_locked(self, node: Optional[str] = None) -> int:
        if node is not None:
            return len(self._idle[node])
        return sum(len(q) for q in self._idle.values())

    def _occupied_locked(self) -> int:
        # 从开始建连到实际关闭，每一条物理连接都在这里占一个位置。
        return self._connecting + self._in_use + self._closing + self._idle_count_locked()

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            idle_total = self._idle_count_locked()
            occupied = self._occupied_locked()
            nodes: Dict[str, Any] = {}
            for n in self._idle:
                nodes[n] = {
                    "created_total": self._node_created[n],
                    "closed_total": self._node_closed[n],
                    "in_use": self._node_in_use[n],
                    "connecting": self._node_connecting[n],
                    "idle": len(self._idle[n]),
                }
            return {
                # 限额
                "max_total": self.max_total,
                "query_slots": self.query_slots,
                "write_slots": self.write_slots,
                # 名额占用
                "query_active": self._query_active,
                "query_free": max(0, self.query_slots - self._query_active),
                "write_active": self._write_active,
                "write_free": 0 if self._write_active else 1,
                # 物理连接 gauge
                "occupied_total": occupied,
                "occupied_peak": self._peak_occupied,
                "connecting": self._connecting,
                "in_use": self._in_use,
                "idle": idle_total,
                "closing": self._closing,
                "physical_open": self._in_use + idle_total,
                # 累计计数（“累计新建数”看 created_total / created_total_by_node）
                "created_total": self._created_total,
                "closed_total": self._closed_total,
                "connect_errors_total": self._connect_errors_total,
                "reuse_total": self._reuse_total,
                "evicted_idle_total": self._evicted_total,
                # 别名，方便不同调用方/页面取值
                "cumulative_created": self._created_total,
                "new_connections_total": self._created_total,
                "created_total_by_node": {
                    n: self._node_created[n] for n in self._idle
                },
                "nodes": nodes,
            }

    # ------------------------------------------------------------------ #
    # 存活探测 / 关闭记账
    # ------------------------------------------------------------------ #
    @staticmethod
    def _alive(conn: Any) -> bool:
        """归还复用前的廉价健康检查；拿不准就按失活处理，关掉重建。"""
        try:
            closed = getattr(conn, "closed", False)
            if closed:
                return False
            info = getattr(conn, "info", None)
            if info is not None:
                status = getattr(info, "transaction_status", None)
                if status is not None and int(status) != 0:
                    # 非 IDLE（事务中/失败/未知）的连接不直接复用。
                    return False
            return True
        except Exception:
            return False

    def _do_close(self, conn: Any, node: str) -> None:
        """实际关闭并在关闭返回后才销账（关闭期间仍计入 occupied）。"""
        try:
            conn.close()
        except Exception as exc:  # 关闭失败不影响记账与腾位
            logger.info("关闭节点 %s 的应用连接时出错（已忽略）：%r", node, exc)
        finally:
            with self._lock:
                self._closing -= 1
                self._closed_total += 1
                self._node_closed[node] += 1

    def _discard_in_use(self, node: str, conn: Any) -> None:
        """使用中连接出错：in_use -> closing，实际 close 后销账。"""
        with self._lock:
            self._in_use -= 1
            self._node_in_use[node] -= 1
            self._closing += 1
        self._do_close(conn, node)

    def _discard_idle_entry(self, node: str, entry: _IdleEntry) -> None:
        # 调用时 entry 已从空闲队列弹出；idle 计数随出队已减少，
        # 用 closing 把它继续留在 occupied 中直到真正关闭。
        with self._lock:
            self._closing += 1
        self._do_close(entry.conn, node)

    # ------------------------------------------------------------------ #
    # 借用 / 新建
    # ------------------------------------------------------------------ #
    def _pop_alive_idle(self, node: str) -> Optional[Any]:
        while True:
            with self._lock:
                queue = self._idle[node]
                entry = queue.popleft() if queue else None
            if entry is None:
                return None
            if self._alive(entry.conn):
                with self._lock:
                    self._in_use += 1
                    self._node_in_use[node] += 1
                    self._reuse_total += 1
                return entry.conn
            # 失活的空闲连接：关掉，继续尝试队列里的下一条。
            self._discard_idle_entry(node, entry)

    def _choose_victim_locked(self, request_node: str) -> Optional[Tuple[str, _IdleEntry]]:
        """选一条最久未用的空闲连接驱逐；优先驱逐*其他节点*的连接。"""
        best: Optional[Tuple[str, _IdleEntry]] = None
        for node, queue in self._idle.items():
            if not queue:
                continue
            candidate = queue[0]  # deque 左端最旧
            if best is None:
                best = (node, candidate)
                continue
            other_rank_better = node != request_node and best[0] == request_node
            same_rank_older = (
                (node == request_node) == (best[0] == request_node)
                and candidate.returned_at < best[1].returned_at
            )
            if other_rank_better or same_rank_older:
                best = (node, candidate)
        if best is None:
            return None
        node, entry = best
        try:
            self._idle[node].remove(entry)
        except ValueError:
            return None
        return node, entry

    def _reserve_connect_slot(self, node: str) -> None:
        """确保物理总数 < max_total 后预留一个“建连中”位置。

        满额时同步驱逐并实际关闭空闲连接；整个过程 occupied 永不超过上限。
        """
        while True:
            victim: Optional[Tuple[str, _IdleEntry]] = None
            with self._lock:
                if self._occupied_locked() < self.max_total:
                    self._connecting += 1
                    self._node_connecting[node] += 1
                    peak = self._occupied_locked()
                    if peak > self._peak_occupied:
                        self._peak_occupied = peak
                    return
                chosen = self._choose_victim_locked(node)
                if chosen is None:
                    raise NoConnectionCapacity(
                        f"A/B 应用连接已达上限 {self.max_total} 且没有可关闭的空闲连接"
                    )
                victim = chosen
                # idle 出队后转入 closing，物理名额在真正关闭前不释放。
                self._closing += 1
                self._evicted_total += 1
            victim_node, victim_entry = victim
            logger.info(
                "应用连接数达上限 %s，驱逐节点 %s 的一条空闲连接以为节点 %s 腾位",
                self.max_total, victim_node, node,
            )
            self._do_close(victim_entry.conn, victim_node)

    def _open_new(self, node: str) -> Any:
        self._reserve_connect_slot(node)
        dsn = self._dsn_for(node)
        try:
            conn = self._connector(dsn)
        except Exception:
            with self._lock:
                self._connecting -= 1
                self._node_connecting[node] -= 1
                self._connect_errors_total += 1
            raise
        with self._lock:
            self._connecting -= 1
            self._node_connecting[node] -= 1
            self._created_total += 1
            self._node_created[node] += 1
            self._in_use += 1
            self._node_in_use[node] += 1
            peak = self._occupied_locked()
            if peak > self._peak_occupied:
                self._peak_occupied = peak
        return conn

    def _borrow_or_open(self, node: str) -> Any:
        conn = self._pop_alive_idle(node)
        if conn is not None:
            return conn
        return self._open_new(node)

    def _return_idle(self, node: str, conn: Any) -> None:
        if not self._alive(conn):
            self._discard_in_use(node, conn)
            return
        with self._lock:
            self._in_use -= 1
            self._node_in_use[node] -= 1
            self._idle[node].append(_IdleEntry(conn, self._clock()))

    # ------------------------------------------------------------------ #
    # 名额 + 连接的统一租约
    # ------------------------------------------------------------------ #
    def _acquire_query_slot(self) -> None:
        with self._lock:
            if self._query_active >= self.query_slots:
                stats = self.stats()
                raise QuerySlotsFull(
                    f"查询名额已满：{self.query_slots} 个名额都已借出或正在建连，请稍后重试",
                    stats=stats,
                )
            self._query_active += 1

    @contextmanager
    def connection(self, node: str, purpose: str = "query") -> Iterator[Any]:
        """借出一条节点 ``node`` 的应用连接。

        :param purpose: ``"query"`` 占 3 个全局查询名额之一；
                        ``"write"`` 占唯一的录入预留名额。
        """
        if node not in self._idle:
            raise PoolError(f"未知节点 {node}")

        is_write = purpose == "write"
        if is_write:
            # 录入只与其他录入互斥，绝不查询名额互斥。
            self._write_gate.acquire()
            with self._lock:
                self._write_active = True
        else:
            self._acquire_query_slot()

        conn: Any = None
        returned_normally = False
        try:
            conn = self._borrow_or_open(node)
            yield conn
            returned_normally = True
        finally:
            try:
                if conn is not None:
                    if returned_normally:
                        self._return_idle(node, conn)
                    else:
                        self._discard_in_use(node, conn)
            finally:
                if is_write:
                    with self._lock:
                        self._write_active = False
                    self._write_gate.release()
                else:
                    with self._lock:
                        self._query_active -= 1

    # ------------------------------------------------------------------ #
    # 关闭全部空闲连接（进程退出/测试收尾用）
    # ------------------------------------------------------------------ #
    def close_all_idle(self) -> int:
        victims = []
        with self._lock:
            for node, queue in self._idle.items():
                while queue:
                    entry = queue.popleft()
                    self._closing += 1
                    victims.append((node, entry))
        for node, entry in victims:
            self._do_close(entry.conn, node)
        return len(victims)
