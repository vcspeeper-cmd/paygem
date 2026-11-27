"""通道池并发/限速/熔断单测。"""
import time

from paygem.channels import COOLDOWN_BASE_S, FAIL_THRESHOLD, Channel, ChannelPool
from paygem.config import ChannelConfig


def test_channel_respects_max_concurrency():
    ch = Channel(cfg=ChannelConfig(name="a", max_concurrency=2, rate_per_sec=1000))
    now = time.monotonic()
    assert ch.acquire(now) is True
    assert ch.acquire(now) is True
    assert ch.acquire(now) is False  # 超并发
    ch.release(True, 1.0, 1)
    assert ch.acquire(time.monotonic()) is True


def test_channel_rate_limit():
    ch = Channel(cfg=ChannelConfig(name="a", max_concurrency=100, rate_per_sec=2))
    now = time.monotonic()
    assert ch.acquire(now) is True
    assert ch.acquire(now) is True
    assert ch.acquire(now) is False  # 1s 窗口内已满 2 次


def test_channel_cooldown_after_failures():
    ch = Channel(cfg=ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000))
    for _ in range(FAIL_THRESHOLD):
        now = time.monotonic()
        assert ch.acquire(now) is True
        ch.release(False, 0.0, 1, "boom")
    assert ch.available(time.monotonic()) is False
    st = ch.state()
    assert st["healthy"] is False
    assert st["cooldown_s_left"] > 0
    assert st["consecutive_failures"] == FAIL_THRESHOLD
    # 成功一次即恢复
    ch.cooldown_until = 0.0
    now = time.monotonic()
    assert ch.acquire(now) is True
    ch.release(True, 3.0, 1)
    assert ch.state()["consecutive_failures"] == 0


def test_pool_prefers_least_loaded():
    cfgs = [
        ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000),
        ChannelConfig(name="b", max_concurrency=4, rate_per_sec=1000),
    ]
    pool = ChannelPool(cfgs)
    picked = [pool.acquire(timeout=1.0).name for _ in range(4)]
    # 4 次分配应尽量均摊
    assert picked.count("a") == 2 and picked.count("b") == 2


def test_pool_returns_none_when_saturated():
    pool = ChannelPool([ChannelConfig(name="a", max_concurrency=1, rate_per_sec=1000)])
    assert pool.acquire(timeout=0.2) is not None
    assert pool.acquire(timeout=0.2) is None


def test_pool_snapshot_shape():
    pool = ChannelPool([ChannelConfig(name="a", max_concurrency=8)])
    snap = pool.snapshot()
    assert snap["total_concurrency"] == 8
    assert snap["inflight"] == 0
    assert snap["healthy"] == 1
    assert snap["channels"][0]["name"] == "a"
