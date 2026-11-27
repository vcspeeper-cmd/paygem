"""维度闸门：只允许 3072 维，其它维度必须被拒绝。

背景：3072 是 gemini-embedding-2 的原生维度。其它维度是 MRL 截断产物，
同一文本在不同维度下向量不同、缓存 key 不同、单批条数与吞吐口径也全不同。
所以从 HTTP 层到库层到配置层统一禁掉，不做静默降级。
"""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request

import pytest

from paygem.channels import ChannelPool
from paygem.client import EmbeddingClient
from paygem.config import ChannelConfig, Settings, load_settings
from paygem.gemini import MAX_BATCH, ONLY_DIM, build_batch_embed, check_dim, max_batch_for_dim
from paygem.server import make_server
from paygem.transport import TransportResult


# ---------------------------------------------------------------------------
# 1. 库层：check_dim
# ---------------------------------------------------------------------------
def test_none_means_3072():
    assert check_dim(None) == 3072
    assert ONLY_DIM == 3072


def test_3072_accepted():
    assert check_dim(3072) == 3072
    assert check_dim("3072") == 3072
    assert check_dim(3072.0) == 3072


@pytest.mark.parametrize("bad", [768, 1536, 1024, 256, 1, 0, -1, 4096])
def test_other_dims_rejected(bad):
    with pytest.raises(ValueError) as ei:
        check_dim(bad)
    assert "只支持 3072 维" in str(ei.value)


@pytest.mark.parametrize("bad", ["abc", "", None if False else "7 6 8", [3072]])
def test_non_integer_rejected(bad):
    with pytest.raises(ValueError):
        check_dim(bad)


# ---------------------------------------------------------------------------
# 2. 批大小 / 请求体
# ---------------------------------------------------------------------------
def test_max_batch_only_for_3072():
    assert MAX_BATCH == 15
    assert max_batch_for_dim(None) == 15
    assert max_batch_for_dim(3072) == 15
    for bad in (768, 1536):
        with pytest.raises(ValueError):
            max_batch_for_dim(bad)


def test_build_batch_embed_rejects_other_dim():
    with pytest.raises(ValueError):
        build_batch_embed("gemini-embedding-2", ["a"], output_dimensionality=768)
    body = build_batch_embed("gemini-embedding-2", ["a"], output_dimensionality=3072)
    assert body["requests"][0]["outputDimensionality"] == 3072


# ---------------------------------------------------------------------------
# 3. 配置层：启动即失败
# ---------------------------------------------------------------------------
def test_load_settings_rejects_other_dim(tmp_path):
    cfg = tmp_path / "paygem.json"
    cfg.write_text(json.dumps({"output_dimensionality": 768}), encoding="utf-8")
    with pytest.raises(ValueError):
        load_settings(cfg)


def test_load_settings_accepts_3072(tmp_path):
    cfg = tmp_path / "paygem.json"
    cfg.write_text(json.dumps({"output_dimensionality": 3072}), encoding="utf-8")
    s = load_settings(cfg)
    assert s.output_dimensionality == 3072


# ---------------------------------------------------------------------------
# 4. HTTP 层：400
# ---------------------------------------------------------------------------
class _FakeTransport:
    def __init__(self, dim=3072):
        self.dim = dim
        self.calls = 0

    def post(self, path, body, account):
        self.calls += 1
        if "requests" in body:
            texts = [r["content"]["parts"][0]["text"] for r in body["requests"]]
            payload = {"embeddings": [{"values": self._vec(t)} for t in texts]}
        else:
            payload = {"embedding": {"values": self._vec(body["content"]["parts"][0]["text"])}}
        return TransportResult(payload=payload, latency_ms=1.0, channel=account)

    def _vec(self, text):
        base = sum(ord(c) for c in text) % 97
        return [round((base + i) / 1000.0, 6) for i in range(self.dim)]


@pytest.fixture()
def live_server():
    s = Settings()
    s.model = "gemini-embedding-2"
    s.batch_size = 4
    s.cache_size = 100
    s.host = "127.0.0.1"
    s.port = 0
    s.channels = [ChannelConfig(name="t1", max_concurrency=4, rate_per_sec=1000)]
    transport = _FakeTransport()
    client = EmbeddingClient(s, pool=ChannelPool(s.channel_cfgs()), transport=transport)
    srv = make_server(s, client)
    port = srv.server_address[1]
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        yield f"http://127.0.0.1:{port}", transport
    finally:
        srv.shutdown()
        srv.server_close()


def _post(url, payload):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def test_http_rejects_768(live_server):
    base, transport = live_server
    code, body = _post(f"{base}/v1/embeddings", {"input": "hi", "dimensions": 768})
    assert code == 400
    assert body["error"]["type"] == "invalid_request"
    assert "只支持 3072 维" in body["error"]["message"]
    assert transport.calls == 0, "非法维度不得打到上游"


def test_http_rejects_output_dimensionality_alias(live_server):
    base, transport = live_server
    code, body = _post(f"{base}/v1/embeddings", {"input": "hi", "outputDimensionality": 1536})
    assert code == 400
    assert transport.calls == 0


def test_http_accepts_3072(live_server):
    base, transport = live_server
    code, body = _post(f"{base}/v1/embeddings", {"input": "hi", "dimensions": 3072})
    assert code == 200
    assert len(body["data"][0]["embedding"]) == 3072
    assert transport.calls == 1


def test_http_default_is_3072(live_server):
    base, transport = live_server
    code, body = _post(f"{base}/v1/embeddings", {"input": "hi"})
    assert code == 200
    assert len(body["data"][0]["embedding"]) == 3072
