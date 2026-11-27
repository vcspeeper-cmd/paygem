"""session 凭证池测试。

核心验收标准：
1. 同一个 (method, path) 下 N 条凭证 = N 个独立 channel = N 倍并发；
   并发取凭证必须拿到**不同**的条目（这是并发的前提）。
2. 单条凭证同一时刻只被一个请求持有（网关 session_capacity_reserved 约束）。
3. 池满时按 LRU 淘汰，不淘汰正在使用中的条目。
4. 落盘/载入往返一致，且兼容旧的单条 dict 格式。
5. 池规模配置驱动（不硬编码 4）：饱和触发扩容、扩容失败退避、池空+退避快速失败。
"""

from __future__ import annotations

import base64
import importlib.util
import json
import sys
import threading
import time

import pytest


def _load_proxy():
    """真实实现已移入包内（``paygem/usdt_proxy.py``），直接复用同一份。

    以前用 importlib 从 scripts/ 按文件路径加载，导致实现有两份拷贝、
    测试和线上跑的可能是不同代码。现在单一实现，测试即测线上那份。
    """
    from paygem import usdt_proxy

    return usdt_proxy


@pytest.fixture()
def proxy(tmp_path, monkeypatch):
    mod = _load_proxy()
    monkeypatch.setattr(mod, "SESSION_FILE", str(tmp_path / "session-cache.json"))
    monkeypatch.setattr(mod, "SESSION_POOL_MIN", 1)
    monkeypatch.setattr(mod, "SESSION_POOL_MAX", 4)
    monkeypatch.setattr(mod, "GROW_BACKOFF_S", 60.0)
    monkeypatch.setattr(mod, "GROW_SETTLE_S", 20.0)
    monkeypatch.setattr(mod, "GROW_MAX_FAILS", 2)
    monkeypatch.setattr(mod, "_SESSION_CACHE", {})
    monkeypatch.setattr(mod, "_GROW_INFLIGHT", {})
    monkeypatch.setattr(mod, "_GROW_BLOCKED_UNTIL", {})
    monkeypatch.setattr(mod, "_GROW_WATCH", {})
    monkeypatch.setattr(mod, "_GROW_FAILURES", {})
    return mod


def _auth(channel: str) -> str:
    """伪造一条结构真实的凭证 header（payload.channelId 可被 _chan_of 解出）。"""
    payload = {"challenge": {"id": "cid"}, "payload": {"action": "open", "channelId": channel}}
    raw = json.dumps(payload, separators=(",", ":")).encode()
    return "Payment " + base64.urlsafe_b64encode(raw).decode().rstrip("=")


def test_chan_of_roundtrip(proxy):
    assert proxy._chan_of(_auth("9ecQFTo1Y3hZNEmBH33EDzXQKJ5")) == "9ecQFTo1Y3hZ"
    assert proxy._chan_of("garbage") == "?"


def test_add_dedupes_and_refreshes_ts(proxy):
    key = "POST /v1beta/models/x:embedContent"
    a = _auth("chanA")
    assert proxy._pool_add(key, a, 100.0) is True
    assert proxy._pool_add(key, a, 200.0) is False
    pool = proxy._SESSION_CACHE[key]
    assert len(pool) == 1
    assert pool[0]["ts"] == 200.0


def test_pool_gives_distinct_entries_concurrently(proxy):
    """并发 3 个请求必须拿到 3 条不同凭证（= 3 个 channel 并行）。"""
    key = "POST /v1beta/models/x:embedContent"
    for ch in ("chanA", "chanB", "chanC"):
        proxy._pool_add(key, _auth(ch), time.time())

    got: list[str] = []
    lock = threading.Lock()
    barrier = threading.Barrier(3)

    def worker():
        barrier.wait()
        entry, queued, grow = proxy._pool_pick(key, time.time())
        assert entry is not None and queued is False and grow is False
        with lock:
            got.append(entry["ch"])
        time.sleep(0.05)  # 模拟上游请求耗时
        entry["lock"].release()

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)

    assert sorted(got) == ["chanA", "chanB", "chanC"]


def test_same_entry_is_serialized(proxy):
    """池已达上限且只有 1 条凭证时，第二个请求必须排队（queued=True）。"""
    key = "POST /v1beta/models/x:embedContent"
    proxy.SESSION_POOL_MAX = 1
    proxy._pool_add(key, _auth("solo"), time.time())

    first, q1, g1 = proxy._pool_pick(key, time.time())
    assert first is not None and q1 is False and g1 is False

    result: dict = {}

    def second():
        entry, queued, grow = proxy._pool_pick(key, time.time())
        result["entry"] = entry
        result["queued"] = queued
        result["grow"] = grow

    t = threading.Thread(target=second)
    t.start()
    time.sleep(0.1)
    assert t.is_alive(), "第二条请求应在排队"
    first["lock"].release()
    t.join(timeout=5)
    assert result["queued"] is True
    assert result["grow"] is False
    assert result["entry"] is first
    result["entry"]["lock"].release()


def test_empty_pool_requests_growth(proxy):
    """池空且未退避 → grow=True，让上游 402 去开第一条 session。"""
    key = "POST /nope"
    entry, queued, grow = proxy._pool_pick(key, time.time())
    assert entry is None and queued is False and grow is True
    assert proxy._GROW_INFLIGHT[key] == 1
    proxy._pool_grow_done(key)
    assert key not in proxy._GROW_INFLIGHT


def test_saturated_pool_requests_growth(proxy):
    """池里条目全忙且未达上限 → 放行一条去扩容（grow=True）。"""
    key = "POST /v1beta/models/x:embedContent"
    proxy.SESSION_POOL_MAX = 3
    now = time.time()
    proxy._pool_add(key, _auth("c1"), now)
    proxy._pool_add(key, _auth("c2"), now + 1)
    e1, _, g1 = proxy._pool_pick(key, now + 2)
    e2, _, g2 = proxy._pool_pick(key, now + 2)
    assert e1 and e2 and g1 is False and g2 is False
    entry, queued, grow = proxy._pool_pick(key, now + 3)
    assert entry is None and queued is False and grow is True
    e1["lock"].release()
    e2["lock"].release()
    proxy._pool_grow_done(key)


def test_below_min_grows_in_parallel_then_single_flight(proxy):
    """低于基线：并发扩容快速补齐；达到基线后：单飞渐进。"""
    key = "POST /v1beta/models/x:embedContent"
    proxy.SESSION_POOL_MIN = 3
    proxy.SESSION_POOL_MAX = 6
    now = 1000.0

    # 池空 + 基线 3 → 前几个请求都放行扩容（并发补齐基线）
    for i in range(3):
        entry, queued, grow = proxy._pool_pick(key, now)
        assert entry is None and grow is True
        assert proxy._GROW_INFLIGHT[key] == i + 1
    for _ in range(3):
        proxy._pool_grow_done(key)
    assert key not in proxy._GROW_INFLIGHT

    # 池里 3 条全忙 = 已达基线 → 单飞扩容一条
    for i, ch in enumerate(("c1", "c2", "c3")):
        proxy._pool_add(key, _auth(ch), now + i)
    held = []
    for _ in range(3):
        e, _, _ = proxy._pool_pick(key, now + 10)
        assert e is not None
        held.append(e)
    entry, queued, grow = proxy._pool_pick(key, now + 10)
    assert entry is None and grow is True
    assert proxy._GROW_INFLIGHT[key] == 1

    # 已有一条在扩 → 不再放行第二条（单飞），空闲条目优先
    held[0]["lock"].release()
    e, queued, grow = proxy._pool_pick(key, now + 11)
    assert e is not None and queued is False and grow is False
    e["lock"].release()
    held[1]["lock"].release()
    held[2]["lock"].release()
    proxy._pool_grow_done(key)


def test_pool_at_max_queues_instead_of_growing(proxy):
    """已达上限且全忙 → 不扩容，纯排队（queued=True）。"""
    key = "POST /v1beta/models/x:embedContent"
    proxy.SESSION_POOL_MAX = 2
    now = time.time()
    proxy._pool_add(key, _auth("c1"), now)
    proxy._pool_add(key, _auth("c2"), now + 1)
    e1, _, _ = proxy._pool_pick(key, now + 2)
    e2, _, _ = proxy._pool_pick(key, now + 2)
    assert e1 and e2

    got: dict = {}

    def third():
        entry, queued, grow = proxy._pool_pick(key, now + 3)
        got.update(entry=entry, queued=queued, grow=grow)

    t = threading.Thread(target=third)
    t.start()
    time.sleep(0.1)
    assert t.is_alive(), "池满且全忙时应排队"
    e1["lock"].release()
    t.join(timeout=5)
    assert got["queued"] is True and got["grow"] is False
    got["entry"]["lock"].release()
    e2["lock"].release()


def test_growth_failure_backs_off_after_max_fails(proxy):
    """观察窗口内池没长大 → 记一次失败；连续 GROW_MAX_FAILS 次后才退避。

    只失败一次不锁死（网络抖动不该让服务停 60s），但连续失败必须退避，
    否则每个请求都会去撞一次注定失败的链上 open。
    """
    key = "POST /v1beta/models/x:embedContent"
    now = 1000.0
    assert proxy.GROW_MAX_FAILS == 2

    # 第 1 轮：放行 → 窗口到点池仍空 → 失败 1 次（未达上限，仍可再试）
    _, _, grow = proxy._pool_pick(key, now)
    assert grow is True
    proxy._pool_grow_done(key)
    assert proxy._GROW_WATCH[key][0] == now + proxy.GROW_SETTLE_S
    entry, _, grow = proxy._pool_pick(key, now + proxy.GROW_SETTLE_S + 1)
    assert proxy._GROW_FAILURES[key] == 1
    assert key not in proxy._GROW_BLOCKED_UNTIL
    assert grow is True  # 还能再试一次
    proxy._pool_grow_done(key)

    # 第 2 轮：再失败 → 达到上限 → 退避
    t2 = now + proxy.GROW_SETTLE_S + 2
    entry, _, grow = proxy._pool_pick(key, t2 + proxy.GROW_SETTLE_S + 1)
    assert proxy._GROW_FAILURES[key] == 2
    blocked_until = proxy._GROW_BLOCKED_UNTIL[key]
    assert blocked_until > t2
    assert entry is None and grow is False

    # 退避期内：池空 → 快速失败，不再放行（不重复撞链上 open）
    entry, queued, grow = proxy._pool_pick(key, blocked_until - 1)
    assert entry is None and queued is False and grow is False

    # 退避结束 → 重新放行扩容
    entry, queued, grow = proxy._pool_pick(key, blocked_until + 1)
    assert grow is True
    proxy._pool_grow_done(key)


def test_successful_growth_clears_watch_and_failures(proxy):
    """扩容成功（新凭证进池）→ 清掉观察窗口与失败计数，不会被误判为退避。"""
    key = "POST /v1beta/models/x:embedContent"
    now = 1000.0
    proxy._GROW_FAILURES[key] = 1
    _, _, grow = proxy._pool_pick(key, now)
    assert grow is True
    assert key in proxy._GROW_WATCH
    assert proxy._pool_add(key, _auth("newborn"), now + 1) is True
    assert key not in proxy._GROW_WATCH
    assert key not in proxy._GROW_FAILURES
    proxy._pool_grow_done(key)


def test_pool_size_is_config_driven(proxy):
    """池规模来自配置，不硬编码：min/max/退避都可被覆盖，非法值不炸。"""
    proxy._apply_pool_cfg({"min": 2, "max": 5, "grow_backoff_s": 7, "grow_settle_s": 3})
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (2, 5)
    assert proxy.GROW_BACKOFF_S == 7.0 and proxy.GROW_SETTLE_S == 3.0
    # min>max 自相矛盾（典型笔误）→ 整层忽略，保持上一层的合法值。
    # 绝不能"宽容修正"成 6/6 —— 那是 1.5 USDT 押金被静默锁死。
    proxy._apply_pool_cfg({"min": 6, "max": 1})
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (2, 5)
    # 非法值不炸，保持原值
    proxy._apply_pool_cfg({"min": "abc"})
    assert proxy.SESSION_POOL_MIN == 2


def test_expired_entries_are_dropped(proxy):
    key = "POST /v1beta/models/x:embedContent"
    proxy._pool_add(key, _auth("old"), time.time() - proxy.SESSION_TTL_S - 10)
    entry, _, grow = proxy._pool_pick(key, time.time())
    assert entry is None
    assert key not in proxy._SESSION_CACHE
    proxy._pool_grow_done(key)


def test_pool_cap_evicts_lru_idle_entry(proxy):
    key = "POST /v1beta/models/x:embedContent"
    now = time.time()
    for i, ch in enumerate(("c1", "c2", "c3", "c4")):
        proxy._pool_add(key, _auth(ch), now + i)
    # 池已满（4）；再进一条应淘汰最旧的 c1
    assert proxy._pool_add(key, _auth("c5"), now + 10) is True
    chans = [e["ch"] for e in proxy._SESSION_CACHE[key]]
    assert "c1" not in chans
    assert "c5" in chans
    assert len(chans) == 4


def test_pool_cap_never_evicts_busy_entry(proxy):
    key = "POST /v1beta/models/x:embedContent"
    now = time.time()
    for i, ch in enumerate(("c1", "c2")):
        proxy._pool_add(key, _auth(ch), now + i)
    proxy.SESSION_POOL_MAX = 2
    busy, _, _ = proxy._pool_pick(key, now + 5)  # 拿走 c1（最旧）
    # c2 空闲 → 应淘汰 c2 而不是在用的 c1
    assert proxy._pool_add(key, _auth("c3"), now + 10) is True
    chans = [e["ch"] for e in proxy._SESSION_CACHE[key]]
    assert busy["ch"] in chans
    assert "c3" in chans
    busy["lock"].release()

    # 两条都在忙 → 拒绝新增（宁可不加，也不淘汰在用的）
    e1, _, _ = proxy._pool_pick(key, now + 20)
    e2, _, _ = proxy._pool_pick(key, now + 20)
    assert e1 and e2 and e1 is not e2
    assert proxy._pool_add(key, _auth("c4"), now + 30) is False
    e1["lock"].release()
    e2["lock"].release()


def test_drop_removes_only_target(proxy):
    key = "POST /v1beta/models/x:embedContent"
    a, b = _auth("chanA"), _auth("chanB")
    proxy._pool_add(key, a, time.time())
    proxy._pool_add(key, b, time.time())
    assert proxy._pool_drop(key, a) is True
    assert [e["ch"] for e in proxy._SESSION_CACHE[key]] == ["chanB"]
    assert proxy._pool_drop(key, a) is False
    assert proxy._pool_drop(key, b) is True
    assert key not in proxy._SESSION_CACHE


def test_save_load_roundtrip_pool(proxy):
    key = "POST /v1beta/models/x:embedContent"
    now = time.time()
    proxy._pool_add(key, _auth("chanA"), now)
    proxy._pool_add(key, _auth("chanB"), now)
    proxy._session_save()

    on_disk = json.load(open(proxy.SESSION_FILE))
    assert isinstance(on_disk[key], list) and len(on_disk[key]) == 2
    assert all("auth" in e and "ts" in e for e in on_disk[key])

    proxy._SESSION_CACHE.clear()
    proxy._session_load()
    assert len(proxy._SESSION_CACHE[key]) == 2
    assert all(isinstance(e["lock"], type(threading.Lock())) for e in proxy._SESSION_CACHE[key])


def test_load_accepts_legacy_single_dict(proxy):
    key = "POST /v1beta/models/x:embedContent"
    legacy = {key: {"auth": _auth("legacy"), "ts": time.time()}}
    with open(proxy.SESSION_FILE, "w") as f:
        json.dump(legacy, f)
    proxy._SESSION_CACHE.clear()
    proxy._session_load()
    assert len(proxy._SESSION_CACHE[key]) == 1
    assert proxy._SESSION_CACHE[key][0]["ch"] == "legacy"


def test_load_skips_expired(proxy):
    key = "POST /v1beta/models/x:embedContent"
    old = {key: [{"auth": _auth("dead"), "ts": time.time() - proxy.SESSION_TTL_S - 5}]}
    with open(proxy.SESSION_FILE, "w") as f:
        json.dump(old, f)
    proxy._SESSION_CACHE.clear()
    proxy._session_load()
    assert key not in proxy._SESSION_CACHE
