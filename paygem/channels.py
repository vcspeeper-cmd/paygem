"""通道池：把 N 个 pay 账户（= N 个 MPP session 身份）聚合成一个高并发池。

设计要点
--------
1. **通道上限 = 并发上限**。embedding 单价为 0，所以限制来自网关/账户的并发与速率，
   而不是余额。每条通道独立持有 ``max_concurrency`` 个并发槽 + 滑动窗口限速。
2. **最少负载优先**：调度时在健康通道里选 ``inflight / max_concurrency`` 最小者，
   并按 ``weight`` 做加权，避免某条通道被打爆。
3. **健康熔断**：连续失败达到阈值 → 指数退避冷却（``cooldown_s``），冷却期内不接单；
   一次成功即清零。
4. **全线程安全**：服务端使用 ThreadingHTTPServer，通道状态由 ``threading.Lock`` 保护。
"""
from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass, field

from .config import ChannelConfig

FAIL_THRESHOLD = 3
COOLDOWN_BASE_S = 5.0
COOLDOWN_MAX_S = 120.0
# 资金/协议类确定性失败（押金不足、币种不匹配）后的快速失败窗口。
# 这类失败重试无意义、且不代表通道不健康，所以不进指数冷却，只做短时熔断：
# 窗口内直接拒绝，避免每个请求都去 spawn 一个 81MB 的 pay 子进程再等 30s。
PAYMENT_BLOCK_S = 5.0


@dataclass
class ChannelStats:
    requests: int = 0
    successes: int = 0
    failures: int = 0
    texts: int = 0
    total_latency_ms: float = 0.0
    last_error: str = ""
    last_used_unix: float = 0.0

    def snapshot(self) -> dict:
        avg = self.total_latency_ms / self.successes if self.successes else 0.0
        return {
            "requests": self.requests,
            "successes": self.successes,
            "failures": self.failures,
            "texts": self.texts,
            "avg_latency_ms": round(avg, 2),
            "last_error": self.last_error,
            "last_used_unix": round(self.last_used_unix, 3),
        }


@dataclass
class Channel:
    cfg: ChannelConfig
    inflight: int = 0
    consecutive_failures: int = 0
    cooldown_until: float = 0.0
    payment_blocked_until: float = 0.0
    payment_blocked_reason: str = ""
    stats: ChannelStats = field(default_factory=ChannelStats)
    _window: deque = field(default_factory=deque)
    lock: threading.Lock = field(default_factory=threading.Lock)

    # ---- 生命周期 -------------------------------------------------------
    @property
    def name(self) -> str:
        return self.cfg.name

    @property
    def account(self) -> str:
        return self.cfg.account or self.cfg.name

    def available(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        if now < self.cooldown_until:
            return False
        if self.inflight >= self.cfg.max_concurrency:
            return False
        return self._rate_ok(now)

    def _rate_ok(self, now: float) -> bool:
        """滑动 1 秒窗口限速。"""
        w = self._window
        while w and now - w[0] > 1.0:
            w.popleft()
        return len(w) < max(1, int(self.cfg.rate_per_sec))

    def load(self) -> float:
        """归一化负载，越小越优先。"""
        return (self.inflight + 0.35 * len(self._window)) / max(1, self.cfg.max_concurrency)

    # ---- 占用/释放 ------------------------------------------------------
    def acquire(self, now: float) -> bool:
        with self.lock:
            if not self.available(now):
                return False
            self.inflight += 1
            self._window.append(now)
            self.stats.requests += 1
            self.stats.last_used_unix = time.time()
            return True

    def release(
        self,
        ok: bool,
        latency_ms: float,
        texts: int,
        err: str = "",
        payment_fault: bool = False,
        capacity_fault: bool = False,
    ) -> None:
        with self.lock:
            self.inflight = max(0, self.inflight - 1)
            if ok:
                self.stats.successes += 1
                self.stats.total_latency_ms += latency_ms
                self.stats.texts += texts
                self.consecutive_failures = 0
                self.cooldown_until = 0.0
                self.payment_blocked_until = 0.0
                self.payment_blocked_reason = ""
            elif payment_fault:
                # 钱/协议问题，不是通道健康问题：不计入指数冷却（否则钱到账后
                # 通道还卡在 120s 冷却里），只做 PAYMENT_BLOCK_S 的快速失败窗口。
                self.stats.failures += 1
                self.stats.last_error = err[:300]
                self.payment_blocked_until = time.monotonic() + PAYMENT_BLOCK_S
                self.payment_blocked_reason = err[:300]
            elif capacity_fault:
                # 上游 session 池暂无容量（503 session_pool_exhausted）：
                # 既不是通道坏了，也不是钱不够 —— 只记账，不冷却、不熔断。
                # 池扩容成功后通道立刻就能用，任何退避都是白等。
                self.stats.failures += 1
                self.stats.last_error = err[:300]
            else:
                self.stats.failures += 1
                self.stats.last_error = err[:300]
                self.consecutive_failures += 1
                if self.consecutive_failures >= FAIL_THRESHOLD:
                    backoff = min(
                        COOLDOWN_MAX_S,
                        COOLDOWN_BASE_S * (2 ** (self.consecutive_failures - FAIL_THRESHOLD)),
                    )
                    self.cooldown_until = time.monotonic() + backoff

    def state(self) -> dict:
        now = time.monotonic()
        with self.lock:
            return {
                "name": self.name,
                "account": self.account,
                "inflight": self.inflight,
                "max_concurrency": self.cfg.max_concurrency,
                "rate_per_sec": self.cfg.rate_per_sec,
                "weight": self.cfg.weight,
                "healthy": now >= self.cooldown_until,
                "cooldown_s_left": round(max(0.0, self.cooldown_until - now), 2),
                "payment_blocked_s_left": round(max(0.0, self.payment_blocked_until - now), 2),
                "consecutive_failures": self.consecutive_failures,
                **self.stats.snapshot(),
            }


class ChannelPool:
    """最少负载优先的通道调度器。"""

    def __init__(self, cfgs: list[ChannelConfig]):
        if not cfgs:
            cfgs = [ChannelConfig(name="paygem")]
        self.channels: list[Channel] = [Channel(cfg=c) for c in cfgs]
        self._cv = threading.Condition()

    def __len__(self) -> int:
        return len(self.channels)

    def acquire(self, timeout: float = 30.0) -> Channel | None:
        """阻塞直到拿到一条可用通道；超时返回 ``None``。"""
        deadline = time.monotonic() + timeout
        with self._cv:
            while True:
                now = time.monotonic()
                candidates = [c for c in self.channels if c.available(now)]
                if candidates:
                    best = min(candidates, key=lambda c: (c.load() / c.cfg.weight, c.name))
                    if best.acquire(now):
                        return best
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._cv.wait(min(0.05, remaining))

    def release(
        self,
        ch: Channel,
        ok: bool,
        latency_ms: float,
        texts: int,
        err: str = "",
        payment_fault: bool = False,
        capacity_fault: bool = False,
    ) -> None:
        ch.release(
            ok,
            latency_ms,
            texts,
            err,
            payment_fault=payment_fault,
            capacity_fault=capacity_fault,
        )
        with self._cv:
            self._cv.notify_all()

    def payment_blocked(self) -> float:
        """返回资金类快速失败窗口的剩余秒数（0 = 未熔断）。

        客户端在拿通道之前先查这个，命中就直接抛 ``kind="payment"`` 的错，
        一个子进程都不 spawn —— 无资金时单请求从 30s 降到微秒级。
        """
        now = time.monotonic()
        left = 0.0
        for c in self.channels:
            with c.lock:
                left = max(left, c.payment_blocked_until - now)
        return max(0.0, left)

    def payment_block_info(self) -> tuple[float, str]:
        """返回 ``(剩余秒数, 最近一条真实支付错误)``，让快速失败也能保留 Custom:58/Custom:1 诊断上下文。"""
        now = time.monotonic()
        best_left = 0.0
        best_reason = ""
        for c in self.channels:
            with c.lock:
                rem = c.payment_blocked_until - now
                if rem > best_left:
                    best_left = rem
                    best_reason = c.payment_blocked_reason or c.stats.last_error
        return max(0.0, best_left), best_reason

    def snapshot(self) -> dict:
        states = [c.state() for c in self.channels]
        return {
            "channels": states,
            "total_concurrency": sum(s["max_concurrency"] for s in states),
            "inflight": sum(s["inflight"] for s in states),
            "healthy": sum(1 for s in states if s["healthy"]),
        }
