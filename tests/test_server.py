"""服务端端到端单测：用假 transport 验证 OpenAI 兼容契约。"""
import json
import threading
import urllib.error
import urllib.request

import pytest

from paygem.channels import ChannelPool
from paygem.client import EmbeddingClient
from paygem.config import ChannelConfig, Settings
from paygem.server import make_server
from paygem.transport import TransportResult


class FakeTransport:
    """按文本长度生成确定性向量的假传输层。"""

    def __init__(self, dim=8, fail_times=0):
        self.dim = dim
        self.fail_times = fail_times
        self.calls = 0

    def post(self, path, body, account):
        self.calls += 1
        if self.calls <= self.fail_times:
            from paygem.transport import PayTransportError

            raise PayTransportError("transient boom", retryable=True)
        if "requests" in body:
            texts = [r["content"]["parts"][0]["text"] for r in body["requests"]]
            payload = {"embeddings": [{"values": self._vec(t)} for t in texts]}
        else:
            text = body["content"]["parts"][0]["text"]
            payload = {"embedding": {"values": self._vec(text)}}
        return TransportResult(payload=payload, latency_ms=1.0, channel=account)

    def _vec(self, text):
        base = sum(ord(c) for c in text) % 97
        return [round((base + i) / 1000.0, 6) for i in range(self.dim)]


def _settings(port=0):
    s = Settings()
    s.model = "gemini-embedding-2"
    s.batch_size = 4
    s.cache_size = 100
    s.host = "127.0.0.1"
    s.port = port
    s.channels = [ChannelConfig(name="t1", max_concurrency=4, rate_per_sec=1000)]
    return s


@pytest.fixture()
def live_server():
    s = _settings()
    transport = FakeTransport()
    client = EmbeddingClient(s, pool=ChannelPool(s.channel_cfgs()), transport=transport)
    srv = make_server(s, client)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        yield f"http://127.0.0.1:{port}", client, transport
    finally:
        srv.shutdown()
        srv.server_close()


def _post(url, payload, headers=None):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def test_embeddings_single_string(live_server):
    base, _, _ = live_server
    code, body = _post(f"{base}/v1/embeddings", {"model": "gemini-embedding-2", "input": "hello"})
    assert code == 200
    assert body["object"] == "list"
    assert len(body["data"]) == 1
    assert len(body["data"][0]["embedding"]) == 8
    assert body["data"][0]["index"] == 0


def test_embeddings_batch_and_order(live_server):
    base, _, _ = live_server
    texts = ["alpha", "beta", "gamma", "delta", "epsilon"]
    code, body = _post(f"{base}/v1/embeddings", {"input": texts})
    assert code == 200
    assert len(body["data"]) == len(texts)
    # 顺序必须与输入一致
    for i, item in enumerate(body["data"]):
        assert item["index"] == i


def test_cache_hit_avoids_second_call(live_server):
    base, client, transport = live_server
    _post(f"{base}/v1/embeddings", {"input": ["dup"]})
    before = transport.calls
    _post(f"{base}/v1/embeddings", {"input": ["dup"]})
    assert transport.calls == before, "重复文本应命中缓存，不再调用上游"


def test_healthz_and_metrics(live_server):
    base, _, _ = live_server
    with urllib.request.urlopen(f"{base}/healthz", timeout=10) as r:
        hz = json.loads(r.read().decode())
    assert hz["ok"] is True
    assert hz["pool"]["total_concurrency"] == 4
    with urllib.request.urlopen(f"{base}/metrics", timeout=10) as r:
        m = json.loads(r.read().decode())
    assert "pool" in m and "cache_entries" in m


def test_models_endpoint(live_server):
    base, _, _ = live_server
    with urllib.request.urlopen(f"{base}/v1/models", timeout=10) as r:
        d = json.loads(r.read().decode())
    ids = {m["id"] for m in d["data"]}
    assert "gemini-embedding-2" in ids


def test_bad_input_rejected(live_server):
    base, _, _ = live_server
    code, body = _post(f"{base}/v1/embeddings", {"input": 123})
    assert code == 400
    assert "error" in body


def test_retry_then_success():
    s = _settings()
    transport = FakeTransport(fail_times=2)
    client = EmbeddingClient(s, pool=ChannelPool(s.channel_cfgs()), transport=transport, max_retries=4)
    res = client.embed(["retry me"])
    assert res.dim == 8
    assert transport.calls >= 3


def test_auth_required_when_api_key_set():
    s = _settings()
    s.api_key = "secret-key"
    client = EmbeddingClient(s, pool=ChannelPool(s.channel_cfgs()), transport=FakeTransport())
    srv = make_server(s, client)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        base = f"http://127.0.0.1:{port}"
        code, _ = _post(f"{base}/v1/embeddings", {"input": "x"})
        assert code == 401
        code, body = _post(
            f"{base}/v1/embeddings", {"input": "x"}, headers={"Authorization": "Bearer secret-key"}
        )
        assert code == 200
    finally:
        srv.shutdown()
        srv.server_close()
