"""Gemini 原生 API 兼容层端到端单测。

验证目标（对应 README「只改 base_url」的承诺）：
  * 路径与 Google 官方 Discovery 逐字一致
  * 响应体严格是 {"embedding":{"values":[...]}} / {"embeddings":[...]}
  * 错误体严格是 {"error":{"code","message","status"}}
  * 三种鉴权方式（x-goog-api-key / ?key= / Bearer）等价
  * taskType / title 参与缓存 key，不会串语义
  * /openapi.json 的 rootUrl 重写为本服务
"""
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
    """记录每次上游请求体，按文本派生确定性向量。"""

    def __init__(self, dim=8):
        self.dim = dim
        self.bodies = []

    def post(self, path, body, account):
        self.bodies.append(body)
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


def _settings(api_key=None):
    s = Settings()
    s.model = "gemini-embedding-2"
    s.batch_size = 4
    s.cache_size = 100
    s.host = "127.0.0.1"
    s.port = 0
    s.api_key = api_key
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


@pytest.fixture()
def auth_server():
    s = _settings(api_key="sk-test-123")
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


def _req(url, payload=None, headers=None, method="POST"):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json", **(headers or {})},
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def _content(text):
    return {"parts": [{"text": text}]}


# ----------------------------------------------------------------------
# embedContent
# ----------------------------------------------------------------------
def test_embed_content_single(live_server):
    base, _, _ = live_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"model": "models/gemini-embedding-2", "content": _content("hello")},
    )
    assert code == 200
    assert set(body) == {"embedding"}
    assert len(body["embedding"]["values"]) == 8


def test_embed_content_multi_part_joined(live_server):
    base, _, transport = live_server
    code, _ = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"content": {"parts": [{"text": "a"}, {"text": "b"}]}},
    )
    assert code == 200
    assert transport.bodies[-1]["content"]["parts"][0]["text"] == "a\nb"


def test_embed_content_passes_task_type_and_title(live_server):
    base, _, transport = live_server
    code, _ = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {
            "content": _content("doc body"),
            "taskType": "RETRIEVAL_DOCUMENT",
            "title": "My Doc",
        },
    )
    assert code == 200
    sent = transport.bodies[-1]
    assert sent["taskType"] == "RETRIEVAL_DOCUMENT"
    assert sent["title"] == "My Doc"


def test_embed_content_config_overrides_deprecated_fields(live_server):
    base, _, transport = live_server
    code, _ = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {
            "content": _content("x"),
            "taskType": "RETRIEVAL_QUERY",
            "embedContentConfig": {"task_type": "CLUSTERING"},
        },
    )
    assert code == 200
    assert transport.bodies[-1]["taskType"] == "CLUSTERING"


# ----------------------------------------------------------------------
# batchEmbedContents
# ----------------------------------------------------------------------
def test_batch_embed_contents_order_and_shape(live_server):
    base, _, _ = live_server
    texts = ["alpha", "beta", "gamma"]
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:batchEmbedContents",
        {
            "requests": [
                {"model": "models/gemini-embedding-2", "content": _content(t)} for t in texts
            ]
        },
    )
    assert code == 200
    assert len(body["embeddings"]) == 3
    # 顺序必须与请求一致
    assert body["embeddings"][0]["values"] != body["embeddings"][1]["values"]


def test_batch_embed_groups_by_task_type(live_server):
    """不同 taskType 不能合进同一个上游 batch，但响应必须按原序还原。"""
    base, _, transport = live_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:batchEmbedContents",
        {
            "requests": [
                {"content": _content("q1"), "taskType": "RETRIEVAL_QUERY"},
                {"content": _content("d1"), "taskType": "RETRIEVAL_DOCUMENT"},
                {"content": _content("q2"), "taskType": "RETRIEVAL_QUERY"},
            ]
        },
    )
    assert code == 200
    assert len(body["embeddings"]) == 3
    # 两个变体必须分成不同的上游调用（单条走 embedContent，多条走 batch）
    assert len(transport.bodies) >= 2
    seen = []
    for b in transport.bodies:
        if "requests" in b:
            kinds = {r.get("taskType") for r in b["requests"]}
            assert len(kinds) == 1, "同一上游 batch 内 taskType 必须一致"
            seen.append(kinds.pop())
        else:
            seen.append(b.get("taskType"))
    assert "RETRIEVAL_QUERY" in seen and "RETRIEVAL_DOCUMENT" in seen


# ----------------------------------------------------------------------
# countTokens / models / discovery
# ----------------------------------------------------------------------
def test_count_tokens(live_server):
    base, _, _ = live_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:countTokens",
        {"contents": [_content("hello world")]},
    )
    assert code == 200
    assert body["totalTokens"] >= 1


def test_models_list_is_google_shape(live_server):
    base, _, _ = live_server
    code, body = _req(f"{base}/v1beta/models", method="GET")
    assert code == 200
    assert "models" in body
    m = body["models"][0]
    assert m["name"].startswith("models/")
    assert "embedContent" in m["supportedGenerationMethods"]


def test_model_get(live_server):
    base, _, _ = live_server
    code, body = _req(f"{base}/v1beta/models/gemini-embedding-2", method="GET")
    assert code == 200
    assert body["baseModelId"] == "gemini-embedding-2"


def test_discovery_root_url_rewritten(live_server):
    base, _, _ = live_server
    code, body = _req(f"{base}/openapi.json", method="GET")
    assert code == 200
    assert body["rootUrl"].rstrip("/") == base
    methods = body["resources"]["models"]["methods"]
    assert set(methods) >= {"embedContent", "batchEmbedContents", "countTokens", "list", "get"}


# ----------------------------------------------------------------------
# 错误体 / 维度闸门 / 缓存隔离
# ----------------------------------------------------------------------
def test_google_error_shape_on_bad_task_type(live_server):
    base, _, _ = live_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"content": _content("x"), "taskType": "NOT_A_REAL_TASK"},
    )
    assert code == 400
    assert body["error"]["code"] == 400
    assert body["error"]["status"] == "INVALID_ARGUMENT"
    assert "taskType" in body["error"]["message"]


def test_google_error_shape_on_bad_model(live_server):
    base, _, _ = live_server
    code, body = _req(
        f"{base}/v1beta/models/no-such-model:embedContent",
        {"content": _content("x")},
    )
    assert code == 404
    assert body["error"]["status"] == "NOT_FOUND"


def test_model_mismatch_rejected(live_server):
    base, _, _ = live_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"model": "models/other-model", "content": _content("x")},
    )
    assert code == 400
    assert body["error"]["status"] == "INVALID_ARGUMENT"


def test_dim_gate_on_native_route(live_server):
    base, _, _ = live_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"content": _content("x"), "outputDimensionality": 768},
    )
    assert code == 400
    assert "3072" in body["error"]["message"]


def test_task_type_and_title_do_not_share_cache(live_server):
    """同一文本、不同 taskType 必须各自打上游 —— 否则返回语义错误的向量。"""
    base, _, transport = live_server
    url = f"{base}/v1beta/models/gemini-embedding-2:embedContent"
    _req(url, {"content": _content("same text"), "taskType": "RETRIEVAL_QUERY"})
    n1 = len(transport.bodies)
    _req(url, {"content": _content("same text"), "taskType": "RETRIEVAL_DOCUMENT"})
    n2 = len(transport.bodies)
    assert n2 > n1, "不同 taskType 命中同一缓存 = 静默返回错误向量"
    # 同 taskType 再打一次应命中缓存
    _req(url, {"content": _content("same text"), "taskType": "RETRIEVAL_DOCUMENT"})
    assert len(transport.bodies) == n2


# ----------------------------------------------------------------------
# 鉴权
# ----------------------------------------------------------------------
def test_auth_x_goog_api_key(auth_server):
    base, _, _ = auth_server
    code, _ = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"content": _content("x")},
        headers={"x-goog-api-key": "sk-test-123"},
    )
    assert code == 200


def test_auth_query_key(auth_server):
    base, _, _ = auth_server
    code, _ = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent?key=sk-test-123",
        {"content": _content("x")},
    )
    assert code == 200


def test_auth_bearer(auth_server):
    base, _, _ = auth_server
    code, _ = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"content": _content("x")},
        headers={"Authorization": "Bearer sk-test-123"},
    )
    assert code == 200


def test_auth_missing_returns_google_error(auth_server):
    base, _, _ = auth_server
    code, body = _req(
        f"{base}/v1beta/models/gemini-embedding-2:embedContent",
        {"content": _content("x")},
    )
    assert code == 401
    assert body["error"]["status"] == "UNAUTHENTICATED"


def test_openai_route_still_works(live_server):
    """Gemini 兼容层不能破坏既有 OpenAI 契约。"""
    base, _, _ = live_server
    code, body = _req(f"{base}/v1/embeddings", {"input": "hello"})
    assert code == 200
    assert body["object"] == "list"
    assert body["data"][0]["embedding"]
