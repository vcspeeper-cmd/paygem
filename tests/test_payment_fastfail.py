"""资金类确定性失败的快速失败链路单测。

背景（2026-11-27 实测）：无资金时 `Custom:1` 曾被当成"通道不健康"，触发
5s→10s→20s→40s 指数冷却，导致每个请求在 `pool.acquire(timeout=30)` 里干等
30 秒才返回 502。这里锁死修复后的语义：

1. `_classify()` 把 MPP 确定性失败归为 `payment`；
2. `Channel.release(payment_fault=True)` 不进指数冷却，只置短熔断窗口；
3. 熔断窗口内客户端直接失败，**不 spawn pay 子进程**；
4. 服务端把这类错误映射成 402 + Retry-After。
"""
import json
import threading
import urllib.error
import urllib.request

import pytest

from paygem.channels import Channel, ChannelPool
from paygem.client import EmbeddingClient
from paygem.config import ChannelConfig, Settings
from paygem.server import make_server
from paygem.transport import PayTransportError, _classify


def test_classify_payment_faults():
    assert _classify('failed simulation: {"InstructionError":[0,{"Custom":1}]}') == "payment"
    assert _classify('failed simulation: {"InstructionError":[0,{"Custom":58}]}') == "payment"
    assert _classify("MPP payment error: Session open failed: RPC error") == "payment"
    assert _classify("Payment rejected by verifier") == "payment"
    # 临时故障仍走可重试路径
    assert _classify("connection reset by peer") == "transport"
    assert _classify("pay fetch timeout 180s") == "transport"
    assert _classify("something else entirely") == ""


def test_classify_real_world_custom_variants():
    """真实日志里的 ``Custom`` 写法五花八门，必须全部命中 payment。

    回归保护：旧实现用固定子串 ``'"custom":1'``（无空格、带引号），
    而链上真实输出是 ``{"Custom": 1}``（key 无引号 + 冒号后空格）→ 匹配失败
    → 资金类错误被误判成内容类 → 触发二分拆批，把一次失败放大成 N 次。
    """
    samples = [
        'InstructionError: [0, {"Custom": 1}]',
        'InstructionError: [0, {"Custom": 58}]',
        'InstructionError: [0, {"Custom":1}]',
        'InstructionError: [0, {"custom" : 58}]',
        'InstructionError: [0, {"custom":1}]',
        "InvalidPayerTokenAccount (58)",
        "insufficient funds for rent",
        "failed simulation: Custom: 1",
        "Session open failed: RPC error",
        "Payment rejected by verifier",
    ]
    for s in samples:
        assert _classify(s) == "payment", f"未命中 payment: {s!r}"

    # 边界：Custom:2 是别的指令错误，不该被当成资金类
    assert _classify('InstructionError: [0, {"Custom": 2}]') == ""
    # 数字前缀不能被误伤（Custom:10 / Custom:580）
    assert _classify('InstructionError: [0, {"Custom": 10}]') == ""
    assert _classify('InstructionError: [0, {"Custom": 580}]') == ""


def test_payment_fault_does_not_trigger_exponential_cooldown():
    ch = Channel(cfg=ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000))
    for _ in range(10):  # 远超 FAIL_THRESHOLD
        assert ch.acquire(ch_now := __import__("time").monotonic()) is True
        ch.release(False, 0.0, 1, "Custom:1", payment_fault=True)
    st = ch.state()
    assert st["consecutive_failures"] == 0          # 不计入健康度
    assert st["healthy"] is True                    # 通道仍然可用
    assert st["cooldown_s_left"] == 0.0
    assert st["payment_blocked_s_left"] > 0         # 只有短熔断窗口


def test_pool_reports_payment_block():
    pool = ChannelPool([ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000)])
    assert pool.payment_blocked() == 0.0
    ch = pool.acquire(timeout=1.0)
    assert ch is not None
    pool.release(ch, False, 0.0, 1, "Custom:1", payment_fault=True)
    assert pool.payment_blocked() > 0.0


class _PaymentFailingTransport:
    """第一次抛 payment 错误，之后调用次数应保持为 1（说明没再 spawn）。"""

    def __init__(self):
        self.calls = 0

    def post(self, path, body, account):
        self.calls += 1
        raise PayTransportError(
            'payment/gateway error: failed simulation: {"InstructionError":[0,{"Custom":1}]}',
            retryable=False,
            kind="payment",
        )


def test_client_fails_fast_without_spawning_again():
    settings = Settings(
        channels=[ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000)],
        dedup_inflight=False,
    )
    tr = _PaymentFailingTransport()
    client = EmbeddingClient(settings, transport=tr, max_retries=4)

    with pytest.raises(PayTransportError) as ei:
        client.embed("first")
    assert getattr(ei.value, "kind", "") == "payment"
    assert tr.calls == 1

    # 熔断窗口内：立刻失败，且不再调用 transport（0 个子进程）
    with pytest.raises(PayTransportError) as ei2:
        client.embed("second")
    assert getattr(ei2.value, "kind", "") == "payment"
    assert tr.calls == 1


def test_server_maps_payment_fault_to_402():
    settings = Settings(
        channels=[ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000)],
        dedup_inflight=False,
        port=0,  # 让内核分配空闲端口（默认 8790 可能被本机其它服务占用）
    )
    tr = _PaymentFailingTransport()
    client = EmbeddingClient(settings, transport=tr, max_retries=1)
    srv = make_server(settings, client)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        body = json.dumps({"model": "gemini-embedding-2", "input": "x"}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/embeddings",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as ei:
            urllib.request.urlopen(req, timeout=10)
        assert ei.value.code == 402
        assert ei.value.headers.get("Retry-After") == "5"
        payload = json.loads(ei.value.read())
        assert payload["error"]["type"] == "payment_required"
    finally:
        srv.shutdown()
        srv.server_close()


# ---------------------------------------------------------------------------
# 容量类（上游 session 池暂无可用容量 = 503 session_pool_exhausted）
#
# 语义与资金类不同：不是通道坏了，也不是钱不够，而是「这一刻没有并发额度」。
# 因此：不冷却通道、不设资金熔断窗口、不重试，直接把 503 + Retry-After 给客户端。
# ---------------------------------------------------------------------------


def test_classify_capacity_fault():
    assert _classify("gateway error: session_pool_exhausted") == "capacity"
    assert _classify('{"error":"session_pool_exhausted","message":"..."}') == "capacity"
    assert _classify("session 池暂无可用容量（扩容退避中或已达上限），请稍后重试") == "capacity"
    # 不能和资金/传输类混淆
    assert _classify('{"InstructionError":[0,{"Custom":1}]}') == "payment"
    assert _classify("connection reset by peer") == "transport"


def test_capacity_fault_does_not_cooldown_channel():
    ch = Channel(cfg=ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000))
    for _ in range(10):  # 远超 FAIL_THRESHOLD
        assert ch.acquire(__import__("time").monotonic()) is True
        ch.release(False, 0.0, 1, "session_pool_exhausted", capacity_fault=True)
    st = ch.state()
    assert st["consecutive_failures"] == 0     # 不计入健康度
    assert st["healthy"] is True               # 通道仍然可用
    assert st["cooldown_s_left"] == 0.0
    assert st["payment_blocked_s_left"] == 0.0  # 也不是资金问题，不设熔断窗口
    assert st["failures"] == 10                 # 但失败要记账


class _CapacityFailingTransport:
    """抛 capacity 错误；调用次数应保持为 1（不重试）。"""

    def __init__(self):
        self.calls = 0

    def post(self, path, body, account):
        self.calls += 1
        raise PayTransportError(
            "payment/gateway error: session_pool_exhausted",
            retryable=False,
            kind="capacity",
        )


def test_client_capacity_fails_fast_without_retry():
    settings = Settings(
        channels=[ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000)],
        dedup_inflight=False,
    )
    tr = _CapacityFailingTransport()
    client = EmbeddingClient(settings, transport=tr, max_retries=4)

    with pytest.raises(PayTransportError) as ei:
        client.embed("first")
    assert getattr(ei.value, "kind", "") == "capacity"
    assert tr.calls == 1  # 不重试

    # 通道没被冷却、也没有资金熔断窗口 → 下一个请求立刻还能再试
    assert client.pool.payment_blocked() == 0.0
    snap = client.pool.snapshot()
    assert snap["healthy"] == len(snap["channels"])  # 通道全部仍健康
    assert all(c["cooldown_s_left"] == 0.0 for c in snap["channels"])


def test_server_maps_capacity_fault_to_503():
    settings = Settings(
        channels=[ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000)],
        dedup_inflight=False,
        port=0,
    )
    tr = _CapacityFailingTransport()
    client = EmbeddingClient(settings, transport=tr, max_retries=4)
    srv = make_server(settings, client)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        body = json.dumps({"model": "gemini-embedding-2", "input": "x"}).encode()
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/embeddings",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as ei:
            urllib.request.urlopen(req, timeout=10)
        assert ei.value.code == 503
        assert ei.value.headers.get("Retry-After") == "5"
        payload = json.loads(ei.value.read())
        assert payload["error"]["type"] == "capacity_exhausted"
    finally:
        srv.shutdown()
        srv.server_close()
    assert tr.calls == 1  # 全程只打一次上游，没有重试放大


def test_custom58_and_timeout_errors_give_actionable_hints():
    """Custom:58 提示开代理；超时映射成 504 + 可操作提示（OpenAI / Gemini 双路由共用）。"""
    s = Settings(
        channels=[ChannelConfig(name="a", max_concurrency=4, rate_per_sec=1000)],
        dedup_inflight=False,
        port=0,
    )

    class _Custom58Transport:
        def post(self, path, body, account):
            raise PayTransportError(
                'payment/gateway error: InstructionError: [0, {"Custom": 58}]',
                retryable=False,
                kind="payment",
            )

    class _TimeoutTransport:
        def post(self, path, body, account):
            raise PayTransportError("pay fetch 超时 45s", retryable=False, kind="transport")

    for tr, expected_code, keyword in (
        (_Custom58Transport(), 402, "usdt_proxy"),
        (_TimeoutTransport(), 504, "超时"),
    ):
        client = EmbeddingClient(s, transport=tr, max_retries=1)
        srv = make_server(s, client)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            for url, payload in (
                (f"http://127.0.0.1:{port}/v1/embeddings", {"input": "x"}),
                (
                    f"http://127.0.0.1:{port}/v1beta/models/gemini-embedding-2:embedContent",
                    {"content": {"parts": [{"text": "x"}]}},
                ),
            ):
                req = urllib.request.Request(
                    url,
                    data=json.dumps(payload).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with pytest.raises(urllib.error.HTTPError) as ei:
                    urllib.request.urlopen(req, timeout=10)
                assert ei.value.code == expected_code
                body = json.loads(ei.value.read())
                assert keyword in body["error"]["message"] or keyword in body["error"].get("hint", "")
        finally:
            srv.shutdown()
            srv.server_close()
