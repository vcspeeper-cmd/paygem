"""跨请求批聚合器 —— 把 N 个 HTTP 请求的文本合并成 M 个上游 batch。

## 为什么需要

paygem 的物理瓶颈不是并发数，是**上游 session 开启次数**：每一次
``pay fetch`` 都是一次 402 挑战 → 一次链上 session open → 一次重试，
实测 ~765 ms。100 个各含 1 条文本的并发请求，当前会 spawn 100 个
``pay fetch`` 子进程 = 100 次链上 session open。

Gemini ``batchEmbedContents`` 单次最多 100 条。把这 100 条合并成 1 次
``pay fetch``，session open 次数从 100 降到 1 —— 这是 100 倍的量级差。

## 三条来自 vcptoolbox 的工程约束

1. **双阈值（linger + 容量）**：首个条目启动计时，后续条目只入队**不重置**
   截止时间。这是 ``ingestionPipeline._scheduleBatch()`` 的原话：
   "固定收集窗口：首个文件启动计时，后续文件只加入 pendingFiles，
   不重置截止时间，避免持续写入导致索引任务无限延期。"
   如果每来一条就重置计时器，高负载下批永远凑不满也永远不 flush → 饥饿。

2. **单飞（single-flight）**：同一 ``(model, dim, text)`` 的并发提交共享一个
   槽位。槽位带引用计数，最后一个等待者离开时才从 pending 表摘除 —— 避免
   "先完成的请求提前摘表，后来的请求又开一个重复槽位"的竞态。

3. **索引化回填（确定性）**：结果按 ``(batch_seq, offset)`` 写回，与完成顺序
   无关。并发 N 与串行 1 的输出逐字节相同 —— 这是并发改造的验收标准，
   对应 ``memo_geometry.rs`` 的
   "Fixed-size chunks + indexed collect + serial reduction =
   thread-count-independent bits."

## 数学结构

- 待处理集合是 ``Set[Key]``，并入操作 = 集合并集（交换 / 结合 / 幂等）
  → 天然 CRDT，任意顺序并入结果相同。
- 槽位回填是 ``slot.vec = vec``（单写者，每个槽位只有一个 worker 写）
  → 无竞争。
- 批次切分按到达顺序 + 固定上限 → 全序，无平局。

## 背压

有界队列（``queue_depth``）+ 固定 worker。队列满时收集线程阻塞在
``put()`` 上，停止继续切批 —— 新提交自然堆在 lane 里等 ``timeout_s``。
不拒绝、不丢请求，只排队（对应 ``storage.rs`` 的
``read_pool: Mutex<Vec<Connection>>`` + ``Condvar`` 语义）。
"""

from __future__ import annotations

import queue
import threading
import time
from typing import Callable, Sequence

from .gemini import MAX_BATCH, max_batch_for_dim

# dispatch(texts, model, dim, task_type, title) -> (vectors, channel_name)
DispatchFn = Callable[
    [list[str], str, "int | None", "str | None", "str | None"],
    "tuple[list[list[float]], str]",
]
# key_fn(model, dim, text, task_type, title) -> cache key
KeyFn = Callable[[str, "int | None", str, "str | None", "str | None"], str]


class _Slot:
    """单个文本的在飞槽位。引用计数保证最后一个等待者才摘表。"""

    __slots__ = ("event", "vec", "err", "refs")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.vec: "list[float] | None" = None
        self.err: "BaseException | None" = None
        self.refs = 0


class _Lane:
    """一个 ``(model, dim, task_type, title)`` 收集道。

    不同 model/dim/task_type/title 的请求不能合进同一个上游 batch，因此分道。
    """

    __slots__ = (
        "model",
        "dim",
        "task_type",
        "title",
        "items",
        "deadline",
        "first_arrival",
    )

    def __init__(
        self,
        model: str,
        dim: "int | None",
        task_type: "str | None",
        title: "str | None" = None,
    ) -> None:
        self.model = model
        self.dim = dim
        self.task_type = task_type
        self.title = title
        self.items: "list[tuple[str, str, _Slot]]" = []
        self.deadline: "float | None" = None
        # 本道当前"累积窗口"的起点。用于 min_batch 判据：从第一条到达算起
        # 最多等 max_wait_ms，超过就必须发车（哪怕只有 1 条）。
        self.first_arrival: "float | None" = None


class _Batch:
    __slots__ = (
        "seq",
        "texts",
        "slots",
        "model",
        "dim",
        "task_type",
        "title",
        "collected_at",
    )

    def __init__(
        self,
        seq: int,
        texts: list[str],
        slots: list[_Slot],
        model: str,
        dim: "int | None",
        task_type: "str | None",
        collected_at: float,
        title: "str | None" = None,
    ) -> None:
        self.seq = seq
        self.texts = texts
        self.slots = slots
        self.model = model
        self.dim = dim
        self.task_type = task_type
        self.title = title
        self.collected_at = collected_at


class BatchAggregator:
    """跨请求批聚合器。

    线程模型（固定 worker + 共享队列，无 work-stealing 竞态）：

        submit() ──► lane.items ──► [collector] ──► queue ──► [worker × N]
             ▲                                                    │
             └──────────── slot.event.set() ◄──────────────────────┘
    """

    def __init__(
        self,
        dispatch: DispatchFn,
        key_fn: KeyFn,
        linger_ms: float = 20.0,
        max_batch: int = MAX_BATCH,
        workers: int = 8,
        queue_depth: int = 64,
        timeout_s: float = 180.0,
        min_batch: int = 1,
        max_wait_ms: float = 0.0,
    ) -> None:
        self._dispatch = dispatch
        self._key = key_fn
        self._linger_s = max(0.0, float(linger_ms)) / 1000.0
        self._max_batch = max(1, min(MAX_BATCH, int(max_batch)))
        self._workers = max(1, int(workers))
        self._timeout_s = float(timeout_s)
        # 成本护栏：每个上游 session 押 0.25 USDT（实测），只服务 1 次
        # pay fetch。所以"1 条文本就发车"= 每条 0.25 U。min_batch 让收集器
        # 在凑不够 min_batch 条时继续等，直到 max_wait_ms 才认命发车。
        self._min_batch = max(1, int(min_batch))
        self._max_wait_s = max(0.0, float(max_wait_ms)) / 1000.0


        self._pending: "dict[str, _Slot]" = {}
        self._pending_lock = threading.Lock()

        self._lanes: "dict[tuple, _Lane]" = {}
        self._cv = threading.Condition()

        self._batches: "queue.Queue[_Batch | None]" = queue.Queue(
            maxsize=max(1, int(queue_depth))
        )
        self._seq = 0

        self._closed = False
        self._stats_lock = threading.Lock()
        self._stats = {
            "batches": 0,
            "texts": 0,
            "saved_sessions": 0,
            "max_batch_seen": 0,
            "dispatch_errors": 0,
            "split_retries": 0,
        }

        self._threads: list[threading.Thread] = []
        self._start()

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def _start(self) -> None:
        t = threading.Thread(
            target=self._collector_loop, name="paygem-agg-collector", daemon=True
        )
        t.start()
        self._threads.append(t)
        for i in range(self._workers):
            w = threading.Thread(
                target=self._worker_loop, name=f"paygem-agg-worker-{i}", daemon=True
            )
            w.start()
            self._threads.append(w)

    def close(self, timeout: float = 5.0) -> None:
        """优雅关闭：通知收集线程退出，给每个 worker 投一个哨兵。"""
        with self._cv:
            self._closed = True
            self._cv.notify_all()
        deadline = time.perf_counter() + timeout
        for _ in range(self._workers):
            remain = deadline - time.perf_counter()
            if remain <= 0:
                break
            try:
                self._batches.put(None, timeout=remain)
            except queue.Full:
                break

    # ------------------------------------------------------------------
    # 对外接口
    # ------------------------------------------------------------------
    def submit(
        self,
        texts: Sequence[str],
        model: str,
        dim: "int | None",
        task_type: "str | None",
        title: "str | None" = None,
    ) -> list[list[float]]:
        """提交一批文本，阻塞直到全部拿到向量。

        返回列表与 ``texts`` 严格同序同长。相同文本在同一个调用内只算一次，
        但输出里每个位置都有值。
        """
        if not texts:
            return []

        keys = [self._key(model, dim, t, task_type, title) for t in texts]
        slots: list[_Slot] = []
        mine: list[int] = []

        with self._pending_lock:
            for i, k in enumerate(keys):
                slot = self._pending.get(k)
                if slot is None:
                    slot = _Slot()
                    self._pending[k] = slot
                    mine.append(i)
                slot.refs += 1
                slots.append(slot)

        try:
            if mine:
                self._enqueue(mine, keys, texts, slots, model, dim, task_type, title)

            deadline = time.perf_counter() + self._timeout_s
            out: list[list[float]] = []
            for i, slot in enumerate(slots):
                remain = deadline - time.perf_counter()
                if remain <= 0 or not slot.event.wait(remain):
                    raise TimeoutError(
                        f"批聚合等待超时（{self._timeout_s:.0f}s）: {keys[i][:24]}"
                    )
                if slot.err is not None:
                    raise slot.err
                if slot.vec is None:
                    raise RuntimeError(f"槽位已唤醒但无结果: {keys[i][:24]}")
                out.append(slot.vec)
            return out
        finally:
            # RAII：无论成功/异常/超时，都必须归还引用计数并清理表项。
            # 对应 task_lifecycle.rs 的 "dropped on success, error and unwinding"。
            with self._pending_lock:
                for i, k in enumerate(keys):
                    slot = slots[i]
                    slot.refs -= 1
                    if slot.refs <= 0 and self._pending.get(k) is slot:
                        del self._pending[k]

    # ------------------------------------------------------------------
    def _enqueue(
        self,
        mine: list[int],
        keys: list[str],
        texts: Sequence[str],
        slots: list[_Slot],
        model: str,
        dim: "int | None",
        task_type: "str | None",
        title: "str | None" = None,
    ) -> None:
        """把本请求新建的槽位挂到对应 lane 上。"""
        lane_key = (model, dim, task_type, title)
        with self._cv:
            if self._closed:
                raise RuntimeError("批聚合器已关闭")
            lane = self._lanes.get(lane_key)
            if lane is None:
                lane = _Lane(model, dim, task_type, title)
                self._lanes[lane_key] = lane
            for i in mine:
                lane.items.append((keys[i], texts[i], slots[i]))
            # 双阈值：只有首个条目设置截止时间，后续条目不重置（防饥饿）
            now = time.perf_counter()
            if lane.deadline is None:
                lane.deadline = now + self._linger_s
            if lane.first_arrival is None:
                lane.first_arrival = now
            self._cv.notify()

    def stats(self) -> dict:
        with self._stats_lock:
            s = dict(self._stats)
        with self._cv:
            s["lanes"] = len(self._lanes)
            s["pending_items"] = sum(len(l.items) for l in self._lanes.values())
            s["closed"] = self._closed
        with self._pending_lock:
            s["inflight_keys"] = len(self._pending)
        s["queue_depth"] = self._batches.qsize()
        s["queue_max"] = self._batches.maxsize
        s["workers"] = self._workers
        s["linger_ms"] = self._linger_s * 1000.0
        s["max_batch"] = self._max_batch
        s["min_batch"] = self._min_batch
        s["max_wait_ms"] = self._max_wait_s * 1000.0
        return s

    # ------------------------------------------------------------------
    # 收集线程
    # ------------------------------------------------------------------
    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _collector_loop(self) -> None:
        while True:
            with self._cv:
                if self._closed and not any(l.items for l in self._lanes.values()):
                    return

                now = time.perf_counter()
                ready: list[_Lane] = []
                for lane in self._lanes.values():
                    if not lane.items:
                        continue
                    if len(lane.items) >= self._max_batch:
                        ready.append(lane)  # 容量触发
                        continue
                    if lane.deadline is None or now < lane.deadline:
                        continue
                    # 时间触发。但成本护栏：凑不满 min_batch 条时继续等，
                    # 只要还没超过 max_wait（从第一条到达算起）。
                    # 每个上游 session 押 0.25 USDT，1 条就发车 = 每条 0.25 U。
                    if (
                        self._min_batch > 1
                        and len(lane.items) < self._min_batch
                        and lane.first_arrival is not None
                        and (now - lane.first_arrival) < self._max_wait_s
                    ):
                        lane.deadline = now + self._linger_s
                        continue
                    ready.append(lane)

                if not ready:
                    nearest: "float | None" = None
                    for lane in self._lanes.values():
                        if lane.items and lane.deadline is not None:
                            if nearest is None or lane.deadline < nearest:
                                nearest = lane.deadline
                    if nearest is None:
                        self._cv.wait(0.5)
                    else:
                        self._cv.wait(max(0.001, nearest - time.perf_counter()))
                    continue

                # 锁内只切批，不投递（投递可能阻塞，必须放锁外）
                batches: list[_Batch] = []
                for lane in ready:
                    take = lane.items[: self._max_batch]
                    del lane.items[: self._max_batch]
                    if lane.items:
                        # 还有剩余：给剩余条目一个新的短窗口，避免无限攒批。
                        lane.deadline = time.perf_counter() + self._linger_s
                        lane.first_arrival = time.perf_counter()
                    else:
                        lane.deadline = None
                        lane.first_arrival = None
                    batches.append(
                        _Batch(
                            seq=self._next_seq(),
                            texts=[t for (_k, t, _s) in take],
                            slots=[s for (_k, _t, s) in take],
                            model=lane.model,
                            dim=lane.dim,
                            task_type=lane.task_type,
                            title=lane.title,
                            collected_at=time.perf_counter(),
                        )
                    )

            # 锁外投递：队列满 → 阻塞 → 天然背压
            for batch in batches:
                try:
                    self._batches.put(batch)
                except BaseException as exc:  # noqa: BLE001
                    # 投递失败必须立刻解槽，否则 submit() 要等到超时
                    for slot in batch.slots:
                        slot.err = exc
                        slot.event.set()

    # ------------------------------------------------------------------
    # worker 线程
    # ------------------------------------------------------------------
    def _dispatch_split(
        self,
        texts: list[str],
        model: str,
        dim: "int | None",
        task_type: "str | None",
        depth: int = 0,
        title: "str | None" = None,
    ) -> "tuple[list[list[float]], str]":
        """dispatch 失败时二分重试。

        动机：批聚合把 100 条文本压成 1 次上游调用，代价是"1 条坏文本会拖死
        99 条好文本"。二分重试把损失从 100 条降到 log2 量级。

        只对**内容/协议类**错误拆批：
          * ``kind="payment"``   —— 钱不够，拆了也没用，必须快速失败
          * ``kind="transport"`` —— 上游整体不可达，拆批只会放大流量
          * 其余（4xx/结构/单条超长）—— 拆，把坏的那几条隔离出来
        """
        try:
            return self._dispatch(texts, model, dim, task_type, title)
        except BaseException as exc:  # noqa: BLE001
            kind = getattr(exc, "kind", "")
            if len(texts) <= 1 or depth >= 4 or kind in ("payment", "transport"):
                raise
            mid = len(texts) // 2
            left, _ = self._dispatch_split(
                texts[:mid], model, dim, task_type, depth + 1, title
            )
            right, _ = self._dispatch_split(
                texts[mid:], model, dim, task_type, depth + 1, title
            )
            with self._stats_lock:
                self._stats["split_retries"] += 1
            return left + right, "split"

    def _worker_loop(self) -> None:
        while True:
            batch = self._batches.get()
            if batch is None:
                self._batches.task_done()
                return
            try:
                # 网关响应计量上限 ~1MB：超限的批次按维度切成安全大小，逐块派发。
                limit = max_batch_for_dim(batch.dim)
                if len(batch.texts) > limit:
                    vecs = []
                    for start in range(0, len(batch.texts), limit):
                        part = batch.texts[start : start + limit]
                        v, _ch = self._dispatch_split(
                            part, batch.model, batch.dim, batch.task_type, title=batch.title
                        )
                        vecs.extend(v)
                    _channel = "chunked"
                else:
                    vecs, _channel = self._dispatch_split(
                        batch.texts, batch.model, batch.dim, batch.task_type, title=batch.title
                    )
                if len(vecs) != len(batch.texts):
                    raise RuntimeError(
                        f"批次向量数不符: 期望 {len(batch.texts)}，实得 {len(vecs)}"
                    )

                for slot, vec in zip(batch.slots, vecs):
                    slot.vec = vec
                    slot.event.set()
                with self._stats_lock:
                    self._stats["batches"] += 1
                    self._stats["texts"] += len(batch.texts)
                    self._stats["saved_sessions"] += max(0, len(batch.texts) - 1)
                    if len(batch.texts) > self._stats["max_batch_seen"]:
                        self._stats["max_batch_seen"] = len(batch.texts)
            except BaseException as exc:  # noqa: BLE001
                with self._stats_lock:
                    self._stats["dispatch_errors"] += 1
                # RAII：dispatch 失败也必须解掉全部槽位
                for slot in batch.slots:
                    slot.err = exc
                    slot.event.set()
            finally:
                self._batches.task_done()
