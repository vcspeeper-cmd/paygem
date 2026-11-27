"""高层 Embedding 客户端：批处理 + 去重缓存 + 通道故障转移。

一次 ``embed(texts)`` 的流程：
  1. 按 ``(model, dim, text)`` 命中 LRU 缓存 → 直接返回，零网络。
  2. 未命中的文本去重后按 ``batch_size``（≤100）切片。
  3. 每个切片从通道池拿一条通道，调用 ``batchEmbedContents``。
  4. 失败且可重试 → 换通道重试（指数退避），最多 ``max_retries`` 次。
  5. 结果回填缓存并按原始顺序还原。
"""
from __future__ import annotations

import hashlib
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Iterable, Sequence

from .aggregator import BatchAggregator
from .channels import ChannelPool
from .config import Settings
from .gemini import MAX_BATCH, build_batch_embed, build_embed_content, check_dim, embed_path, max_batch_for_dim, parse_embeddings
from .transport import PayTransport, PayTransportError


@dataclass
class EmbeddingResult:
    vectors: list[list[float]]
    model: str
    dim: int
    cached: int = 0
    computed: int = 0
    batches: int = 0
    latency_ms: float = 0.0
    channels_used: list[str] = field(default_factory=list)

    def as_openai(self, model: str | None = None) -> dict:
        return {
            "object": "list",
            "data": [
                {"object": "embedding", "index": i, "embedding": v}
                for i, v in enumerate(self.vectors)
            ],
            "model": model or self.model,
            "usage": {
                "prompt_tokens": 0,
                "total_tokens": 0,
                "cached_texts": self.cached,
                "computed_texts": self.computed,
            },
        }

    # --- Gemini 原生响应格式 -------------------------------------------
    # 目标：把 ``genai`` SDK 的 base_url 指过来就能跑，返回结构与 Google
    # 官方完全一致（``embedContent`` → ``{"embedding": {...}}``）。
    def as_gemini_single(self) -> dict:
        vec = self.vectors[0] if self.vectors else []
        return {"embedding": {"values": vec}}

    def as_gemini_batch(self) -> dict:
        return {"embeddings": [{"values": v} for v in self.vectors]}


class _LRU:
    def __init__(self, capacity: int):
        self.capacity = max(0, capacity)
        self._d: OrderedDict[str, list[float]] = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: str):
        with self._lock:
            v = self._d.get(key)
            if v is not None:
                self._d.move_to_end(key)
            return v

    def put(self, key: str, value: list[float]) -> None:
        if self.capacity <= 0:
            return
        with self._lock:
            self._d[key] = value
            self._d.move_to_end(key)
            while len(self._d) > self.capacity:
                self._d.popitem(last=False)

    def __len__(self) -> int:
        return len(self._d)


def _key(
    model: str,
    dim: int | None,
    text: str,
    task_type: "str | None" = None,
    title: "str | None" = None,
) -> str:
    """缓存 / 去重 key。

    **必须**包含 ``task_type`` 与 ``title``：Google 的 ``taskType`` 会改变向量
    所处的语义空间（非对称检索里 query 与 document 的向量本就该不同），
    ``title`` 也只对 RETRIEVAL_DOCUMENT 生效但同样参与计算。漏掉它们会让
    RETRIEVAL_QUERY 与 RETRIEVAL_DOCUMENT 命中同一条缓存并返回错误的向量 ——
    这是静默错误，比直接报错危险得多。
    """
    h = hashlib.blake2b(text.encode("utf-8"), digest_size=16).hexdigest()
    variant = f"{task_type or ''}|{title or ''}"
    return f"{model}|{dim or 0}|{variant}|{h}"


class _Inflight:
    """跨请求去重的一个"在飞行中"的槽位。"""

    __slots__ = ("event", "vecs", "err")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.vecs: list[float] | None = None
        self.err: BaseException | None = None


class EmbeddingClient:
    def __init__(
        self,
        settings: Settings,
        pool: ChannelPool | None = None,
        transport: PayTransport | None = None,
        max_retries: int = 4,
    ):
        self.settings = settings
        self.pool = pool or ChannelPool(settings.channel_cfgs())
        self.transport = transport or PayTransport(
            pay_bin=settings.pay_bin,
            gateway=settings.gateway,
            timeout_s=settings.timeout_s,
            rpc_url=getattr(settings, "rpc_url", ""),
        )
        self.max_retries = max(1, max_retries)
        self.cache = _LRU(settings.cache_size)
        self._lock = threading.Lock()
        self._stats = {"calls": 0, "texts": 0, "cache_hits": 0, "errors": 0, "dedup_saved": 0}
        # 请求级去重：key -> _Inflight。相同文本的并发请求只打一次上游。
        self._dedup_enabled = bool(getattr(settings, "dedup_inflight", True))
        self._inflight: dict[str, "_Inflight"] = {}
        self._inflight_lock = threading.Lock()

        # 跨请求批聚合：把 N 个请求的文本合成 M 个上游 batch，
        # 把 session 开启次数（每次 ~765ms + 一次链上交易）从 O(请求数) 降到 O(批次数)。
        self.aggregator: "BatchAggregator | None" = None
        if bool(getattr(settings, "aggregate_enabled", False)):
            self.aggregator = BatchAggregator(
                self._embed_chunk_direct,
                _key,
                linger_ms=float(getattr(settings, "aggregate_linger_ms", 20.0)),
                max_batch=int(getattr(settings, "aggregate_max_batch", MAX_BATCH)),
                workers=int(getattr(settings, "aggregate_workers", 8)),
                queue_depth=int(getattr(settings, "aggregate_queue_depth", 64)),
                timeout_s=float(settings.timeout_s),
                min_batch=int(getattr(settings, "aggregate_min_batch", 1)),
                max_wait_ms=float(getattr(settings, "aggregate_max_wait_ms", 0.0)),
            )

    # ------------------------------------------------------------------
    def embed(
        self,
        texts: str | Sequence[str],
        model: str | None = None,
        output_dimensionality: int | None = None,
        task_type: str | None = None,
        title: str | None = None,
        batch_size: int | None = None,
    ) -> EmbeddingResult:
        single = isinstance(texts, str)
        items: list[str] = [texts] if single else [str(t) for t in texts]
        if not items:
            return EmbeddingResult(vectors=[], model=model or self.settings.model, dim=0)

        model = model or self.settings.model
        # 只允许 3072 维：非 3072 直接抛 ValueError（HTTP 层已提前拦成 400）。
        dim = check_dim(output_dimensionality or self.settings.output_dimensionality)
        t0 = time.perf_counter()

        # 1) 缓存命中
        out: list[list[float] | None] = [None] * len(items)
        missing: dict[str, list[int]] = {}
        cached = 0
        for i, t in enumerate(items):
            hit = self.cache.get(_key(model, dim, t, task_type, title))
            if hit is not None:
                out[i] = hit
                cached += 1
            else:
                missing.setdefault(t, []).append(i)

        # 2) 去重后分批
        uniq = list(missing.keys())
        bs = min(max_batch_for_dim(dim), max(1, batch_size or self.settings.batch_size))
        batches = 0
        channels_used: list[str] = []
        computed = 0

        if self.aggregator is not None and uniq:
            # 跨请求聚合：所有并发请求的未命中文本在聚合器里合并成尽量少的
            # 上游 batch，把 session 开启次数从 O(请求数) 降到 O(批次数)。
            vecs_list = self.aggregator.submit(uniq, model, dim, task_type, title)
            batches = 1
            channels_used = ["aggregate"]
            computed = len(uniq)
            for text, vec in zip(uniq, vecs_list):
                self.cache.put(_key(model, dim, text, task_type, title), vec)
                for idx in missing[text]:
                    out[idx] = vec
        else:
            for start in range(0, len(uniq), bs):
                chunk = uniq[start : start + bs]
                vecs, ch_name = self._embed_chunk(chunk, model, dim, task_type, title)
                batches += 1
                channels_used.append(ch_name)
                computed += len(chunk)
                for text, vec in zip(chunk, vecs):
                    self.cache.put(_key(model, dim, text, task_type, title), vec)
                    for idx in missing[text]:
                        out[idx] = vec

        vectors = [v if v is not None else [] for v in out]
        dims = {len(v) for v in vectors if v}
        if len(dims) > 1:
            raise RuntimeError(f"向量维度不一致: {sorted(dims)}")

        with self._lock:
            self._stats["calls"] += 1
            self._stats["texts"] += len(items)
            self._stats["cache_hits"] += cached

        return EmbeddingResult(
            vectors=vectors,
            model=model,
            dim=(dims.pop() if dims else 0),
            cached=cached,
            computed=computed,
            batches=batches,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
            channels_used=channels_used,
        )

    # ------------------------------------------------------------------
    def _embed_chunk(
        self,
        chunk: list[str],
        model: str,
        dim: int | None,
        task_type: str | None,
        title: str | None = None,
    ) -> tuple[list[list[float]], str]:
        """带跨请求去重的分块嵌入。

        相同 ``(model, dim, text)`` 的并发请求只打一次上游：第一个到达的线程
        成为 owner 真正发请求，其余线程挂在 ``_Inflight.event`` 上等结果。
        对压测/热点文本场景能把上游调用量压掉一个数量级。
        """
        if not self._dedup_enabled or len(chunk) <= 1:
            return self._embed_chunk_direct(chunk, model, dim, task_type, title)

        keys = [_key(model, dim, t, task_type, title) for t in chunk]
        mine: list[int] = []
        waits: dict[str, _Inflight] = {}
        with self._inflight_lock:
            for i, k in enumerate(keys):
                obj = self._inflight.get(k)
                if obj is None:
                    obj = _Inflight()
                    self._inflight[k] = obj
                    mine.append(i)
                else:
                    waits[k] = obj

        # 全部都在飞行中 → 纯等待
        if not mine:
            return self._collect_waits(keys, waits, chunk)

        sub = [chunk[i] for i in mine]
        try:
            vecs, ch_name = self._embed_chunk_direct(sub, model, dim, task_type, title)
        except Exception as exc:  # noqa: BLE001
            with self._inflight_lock:
                for i in mine:
                    obj = self._inflight.pop(keys[i], None)
                    if obj is not None:
                        obj.err = exc
                        obj.event.set()
            raise

        result: list[list[float] | None] = [None] * len(chunk)
        with self._inflight_lock:
            for j, i in enumerate(mine):
                k = keys[i]
                obj = self._inflight.pop(k, None)
                result[i] = vecs[j]
                if obj is not None:
                    obj.vecs = vecs[j]
                    obj.event.set()

        # 等其余线程的结果
        for k, obj in waits.items():
            if not obj.event.wait(timeout=self.settings.timeout_s):
                raise PayTransportError(f"去重等待超时: {k[:24]}", retryable=True)
            if obj.err is not None:
                raise obj.err
        for i, k in enumerate(keys):
            if result[i] is None:
                obj = waits.get(k)
                if obj is not None and obj.vecs is not None:
                    result[i] = obj.vecs
                else:
                    raise PayTransportError(f"去重结果缺失: {k[:24]}", retryable=True)

        with self._lock:
            self._stats["dedup_saved"] += len(waits)
        return [v if v is not None else [] for v in result], ch_name

    def _collect_waits(
        self, keys: list[str], waits: dict[str, _Inflight], chunk: list[str]
    ) -> tuple[list[list[float]], str]:
        for k, obj in waits.items():
            if not obj.event.wait(timeout=self.settings.timeout_s):
                raise PayTransportError(f"去重等待超时: {k[:24]}", retryable=True)
            if obj.err is not None:
                raise obj.err
        out: list[list[float]] = []
        for k in keys:
            obj = waits.get(k)
            if obj is None or obj.vecs is None:
                raise PayTransportError(f"去重结果缺失: {k[:24]}", retryable=True)
            out.append(obj.vecs)
        with self._lock:
            self._stats["dedup_saved"] += len(keys)
        return out, "dedup"

    # ------------------------------------------------------------------
    def _embed_chunk_direct(
        self,
        chunk: list[str],
        model: str,
        dim: int | None,
        task_type: str | None,
        title: str | None = None,
    ) -> tuple[list[list[float]], str]:
        last_err: Exception | None = None
        for attempt in range(self.max_retries):
            # 资金类快速失败：窗口内一个 pay 子进程都不 spawn。
            # 之前这类失败被当成通道故障 → 指数冷却 → 每个请求在 acquire 里
            # 干等 30s 才返回 502（实测 30s/请求），128 并发直接雪崩。
            blocked, reason = self.pool.payment_block_info()
            if blocked > 0:
                tail = f"：{reason}" if reason else ""
                raise PayTransportError(
                    f"支付不可用（约 {blocked:.1f}s 后重试）{tail}",
                    retryable=False,
                    kind="payment",
                )
            ch = self.pool.acquire(timeout=30.0)
            if ch is None:
                raise PayTransportError("通道池全部冷却/满载，30s 内无可用通道", retryable=True)
            ok = False
            payment_fault = False
            capacity_fault = False
            try:
                if len(chunk) == 1:
                    body = build_embed_content(model, chunk[0], dim, task_type, title)
                    path = embed_path(model, batch=False)
                else:
                    body = build_batch_embed(model, chunk, dim, task_type, title)
                    path = embed_path(model, batch=True)
                res = self.transport.post(path, body, ch.account)
                vecs = parse_embeddings(res.payload, expect=len(chunk))
                ok = True
                return vecs, ch.name
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                kind = getattr(exc, "kind", "")
                payment_fault = kind == "payment"
                capacity_fault = kind == "capacity"
                retryable = getattr(exc, "retryable", True)
                # 资金类 / 容量类都是确定性失败：同一时刻重试必然同样失败，
                # 快速上抛让调用方拿到真实原因（402 / 503 + Retry-After）。
                if payment_fault or capacity_fault or not retryable:
                    raise
                if attempt + 1 < self.max_retries:
                    time.sleep(min(4.0, 0.25 * (2**attempt)))
            finally:
                err = "" if ok else str(last_err or "")
                self.pool.release(
                    ch,
                    ok,
                    0.0,
                    len(chunk),
                    err,
                    payment_fault=payment_fault,
                    capacity_fault=capacity_fault,
                )
        raise PayTransportError(f"重试 {self.max_retries} 次仍失败: {last_err}", retryable=True)

    # ------------------------------------------------------------------
    def stats(self) -> dict:
        with self._lock:
            s = dict(self._stats)
        s["cache_entries"] = len(self.cache)
        s["pool"] = self.pool.snapshot()
        if self.aggregator is not None:
            s["aggregator"] = self.aggregator.stats()
        return s

    # ------------------------------------------------------------------
    def close(self) -> None:
        """优雅关闭聚合器（停收集线程 + 投哨兵给 worker）。"""
        if self.aggregator is not None:
            self.aggregator.close()
