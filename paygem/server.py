"""双协议 HTTP 服务端（纯标准库，零额外依赖）。

端点
----
OpenAI 兼容（老用户 / LangChain / LlamaIndex）::

    POST /v1/embeddings     input 为字符串或字符串数组
    GET  /v1/models

Gemini 原生（``google-genai`` SDK / ``curl`` 直接可用，与 Google 官方逐字对齐）::

    POST /v1beta/models/{model}:embedContent
    POST /v1beta/models/{model}:batchEmbedContents
    POST /v1beta/models/{model}:countTokens
    GET  /v1beta/models
    GET  /v1beta/models/{model}

发现与运维::

    GET  /openapi.json     Gemini Discovery 文档（rootUrl 重写为本服务）
    GET  /healthz          存活探针（含通道池概览）
    GET  /metrics /stats   通道/缓存/请求统计（JSON）

鉴权：配置 ``PAYGEM_API_KEY`` 后，以下任一方式等价（Google 用户习惯前两种）::

    Authorization: Bearer <key>
    x-goog-api-key: <key>
    ?key=<key>

错误体：Gemini 路由返回 Google 原生 ``{"error":{"code","message","status"}}``，
OpenAI 路由保持 ``{"error":{"message","type"}}``。两套互不污染。
"""
from __future__ import annotations

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse
import urllib.request

from .client import EmbeddingClient
from .config import EMBED_MODELS, Settings
from .gemini import (
    check_dim,
    count_tokens_response,
    discovery_doc,
    gemini_error,
    models_list_payload,
    normalize_model,
    parse_batch_embed_requests,
    parse_embed_content_request,
)

MAX_BODY_BYTES = 8 * 1024 * 1024

# /v1beta/models/{model}:{method} —— Google 的资源名路径。
# model 段不允许含 ':'，方法名限定为三个 embedding 相关方法。
_GEMINI_POST_RE = re.compile(
    r"^/v1beta/models/(?P<model>[^/:]+):(?P<method>embedContent|batchEmbedContents|countTokens)$"
)
_GEMINI_GET_RE = re.compile(r"^/v1beta/models/(?P<model>[^/:]+)$")


class _Handler(BaseHTTPRequestHandler):
    server_version = "paygem/0.1"
    protocol_version = "HTTP/1.1"

    # 由工厂注入
    settings: Settings
    client: EmbeddingClient
    _sem: "threading.BoundedSemaphore | None" = None

    # ------------------------------------------------------------------
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        if getattr(self.settings, "quiet", False):
            return
        msg = fmt % args if args else fmt
        # `?key=` 是 Google 官方支持的鉴权方式，但它会原样出现在访问日志里。
        # 日志经常被转发到第三方，必须脱敏，否则等于把 API key 写进日志。
        msg = re.sub(r"(key=)[^&\s\"']+", r"\1***", msg)
        super().log_message("%s", msg)

    # ------------------------------------------------------------------
    def _send(self, code: int, payload: Any, headers: dict[str, str] | None = None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # 客户端超时/主动断开是常态（尤其是上游耗时超过客户端 timeout），
            # 不该让 HTTPServer 往 stderr 打 20 行假异常栈污染日志。
            self.close_connection = True

    def _authorized(self) -> bool:
        key = self.settings.api_key
        if not key:
            return True
        # 三种等价鉴权方式（Google 用户习惯前两种，OpenAI 用户习惯第三种）：
        #   x-goog-api-key: <key>
        #   ?key=<key>
        #   Authorization: Bearer <key>
        if self.headers.get("Authorization", "") == f"Bearer {key}":
            return True
        if self.headers.get("x-goog-api-key", "") == key:
            return True
        qs = parse_qs(self.path.partition("?")[2])
        return key in (qs.get("key") or [])

    def _read_json(self) -> dict | None:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return None
        if length <= 0 or length > MAX_BODY_BYTES:
            return None
        raw = self.rfile.read(length)
        try:
            obj = json.loads(raw.decode("utf-8"))
        except Exception:
            return None
        return obj if isinstance(obj, dict) else None

    # ------------------------------------------------------------------
    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if path in ("/healthz", "/health"):
            snap = self.client.pool.snapshot()
            self._send(200, {"ok": True, "service": "paygem", "pool": snap})
            return
        if path == "/__pool":
            # 池状态人话版：把 402 代理的运维数字翻译成「现在该不该动手」。
            self._pool_status()
            return
        if path in ("/metrics", "/stats"):
            self._send(200, self.client.stats())
            return
        if path == "/v1/models":
            self._send(
                200,
                {
                    "object": "list",
                    "data": [
                        {"id": m, "object": "model", "owned_by": "google", "type": "embedding"}
                        for m in EMBED_MODELS
                    ],
                },
            )
            return

        # --- Gemini 原生发现端点 -------------------------------------
        if path in ("/openapi.json", "/v1beta/openapi.json"):
            # 对应 pay.sh 官方 `pay gate api --openapi <Google Discovery JSON>`：
            # rootUrl 重写为本服务，下游 agent/SDK 不必知道上游 URL。
            self._send(200, discovery_doc(self._root_url(), EMBED_MODELS))
            return
        if path == "/v1beta/models":
            self._send(200, models_list_payload(EMBED_MODELS))
            return
        mg = _GEMINI_GET_RE.match(path)
        if mg is not None:
            name = normalize_model(mg.group("model"))
            if name not in EMBED_MODELS:
                self._send(
                    404,
                    gemini_error(
                        404,
                        f"models/{name} is not found for API version v1beta. "
                        "Call GET /v1beta/models to list available models.",
                    ),
                )
                return
            self._send(200, models_list_payload([name])["models"][0])
            return

        self._send(404, {"error": {"message": f"unknown path {path}", "type": "not_found"}})

    # ------------------------------------------------------------------
    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]

        # --- Gemini 原生路由 -----------------------------------------
        mg = _GEMINI_POST_RE.match(path)
        if mg is not None:
            if not self._enter_slot():
                self._send(
                    503,
                    gemini_error(503, "The service is currently overloaded. Please retry."),
                    headers={"Retry-After": "1"},
                )
                return
            try:
                self._do_gemini(mg.group("model"), mg.group("method"))
            finally:
                self._leave_slot()
            return

        if path != "/v1/embeddings":
            self._send(404, {"error": {"message": f"unknown path {path}", "type": "not_found"}})
            return

        # 并发闸门：同时在处理的请求超过 max_inflight 直接 503，
        # 避免 ThreadingHTTPServer 无限开线程把机器打挂。
        if not self._enter_slot():
            self._send(
                503,
                {
                    "error": {
                        "message": "server busy: max_inflight reached",
                        "type": "overloaded",
                    }
                },
            )
            return
        try:
            self._do_embed()
        finally:
            self._leave_slot()

    # ------------------------------------------------------------------
    # Gemini 原生实现
    # ------------------------------------------------------------------
    def _enter_slot(self) -> bool:
        sem = self._sem
        if sem is None:
            return True
        return sem.acquire(blocking=False)

    def _leave_slot(self) -> None:
        sem = self._sem
        if sem is not None:
            sem.release()

    def _root_url(self) -> str:
        """推导本服务的对外 base URL（反代后也能拿到正确值）。"""
        proto = (self.headers.get("X-Forwarded-Proto") or "http").split(",")[0].strip()
        host = (
            self.headers.get("X-Forwarded-Host")
            or self.headers.get("Host")
            or f"{self.settings.host}:{self.settings.port}"
        ).split(",")[0].strip()
        return f"{proto}://{host}"

    def _pool_status(self) -> None:
        """GET /__pool：聚合 402 代理的池状态，并附一句人话 verdict。

        为什么不在本进程自己维护池状态：session 池归代理（
        ``paygem/usdt_proxy.py``）所有，serve 侧只是驱动它。
        重复实现一份 = 两份状态互相漂移。这里只做「读 + 翻译」。

        gateway 不是本地代理时（直连官方网关）如实返回 ``available: false``，
        不编造一个看起来正常的池状态。
        """
        from .doctor import pool_verdict

        gw = (self.settings.gateway or "").rstrip("/")
        host = (urlparse(gw).hostname or "").lower()
        if host not in ("127.0.0.1", "localhost", "::1"):
            self._send(
                200,
                {
                    "available": False,
                    "reason": "gateway 不是本地 402 代理，session 池不在本进程",
                    "gateway": gw,
                    "hint": "去掉 --no-auto-proxy，或手动起本地代理：python3 -m paygem.usdt_proxy --port 8897",
                },
            )
            return

        try:
            with urllib.request.urlopen(f"{gw}/__pool", timeout=2.0) as r:
                proxy = json.loads(r.read().decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            self._send(
                200,
                {
                    "available": False,
                    "reason": f"连不上代理 {gw}/__pool：{type(exc).__name__}: {exc}",
                    "hint": "检查本地代理是否运行：python3 -m paygem.usdt_proxy --port 8897（或 systemctl status paygem-usdt-proxy）",
                },
            )
            return

        payload = {"available": True, "verdict": pool_verdict(proxy)}
        payload.update(proxy)
        self._send(200, payload)

    @staticmethod
    def _contents_text(body: dict) -> str:
        """从 ``CountTokensRequest`` 里拼出全部文本（contents[].parts[].text）。"""
        parts: list[str] = []
        for c in body.get("contents") or []:
            if isinstance(c, dict):
                for p in c.get("parts") or []:
                    if isinstance(p, dict) and isinstance(p.get("text"), str):
                        parts.append(p["text"])
        return "\n".join(parts)

    def _upstream_error_detail(self, exc: Exception) -> tuple[int, dict[str, Any], dict[str, str]]:
        """把内部异常翻译成 ``(http_status, payload_fields, headers)``。

        设计原则：支付/容量/网络故障只在**这一处**翻译，OpenAI 路由和 Gemini 原生
        路由共用同一个判断逻辑（只是外层 JSON 包装形状不同）。
        """
        kind = getattr(exc, "kind", "")
        raw = str(exc)
        low = raw.lower()

        if kind == "payment":
            if "58" in raw or "invalidpayertokenaccount" in low:
                hint = (
                    "pay CLI 选了 USDC 但账户里只有 USDT（Custom:58）。"
                    "请不要加 --no-auto-proxy，或确认本地 USDT 过滤代理（python3 -m paygem.usdt_proxy）正在运行。"
                )
            else:
                hint = (
                    "pay 账户 USDT 余额/押金不足（每条 session 押 0.25 USDT）。"
                    "运行 python3 -m paygem.cli doctor 检查余额，充值后自动恢复，无需重启。"
                )
            return (
                402,
                {
                    "code": 402,
                    "type": "payment_required",
                    "status": "FAILED_PRECONDITION",
                    "message": f"{raw[:400]} | paygem: {hint}",
                    "hint": hint,
                },
                {"Retry-After": "5"},
            )

        if kind == "capacity":
            hint = "session 池正在扩容或退避中，请按 Retry-After 稍后重试；可查 GET /__pool 看池状态。"
            return (
                503,
                {
                    "code": 503,
                    "type": "capacity_exhausted",
                    "status": "UNAVAILABLE",
                    "message": f"{raw[:400]} | paygem: {hint}",
                    "hint": hint,
                },
                {"Retry-After": "5"},
            )

        if "超时" in raw or "timeout" in low or "timed out" in low:
            hint = "上游或 pay 子进程超时；请稍后重试，或跑 python3 -m paygem.cli doctor 检查网络/RPC。"
            return (
                504,
                {
                    "code": 504,
                    "type": "upstream_timeout",
                    "status": "DEADLINE_EXCEEDED",
                    "message": f"{raw[:400]} | paygem: {hint}",
                    "hint": hint,
                },
                {"Retry-After": "2"},
            )

        return (
            502,
            {
                "code": 502,
                "type": "upstream_error",
                "status": "UNAVAILABLE",
                "message": raw[:500],
                "hint": "",
            },
            {},
        )

    def _gemini_upstream_error(self, exc: Exception) -> None:
        """把内部异常翻译成 Google 原生错误体（保留 ``{"error":{"code","message","status"}}``）。"""
        code, info, hdrs = self._upstream_error_detail(exc)
        self._send(
            code,
            gemini_error(code, info["message"], status=info["status"]),
            headers=hdrs or None,
        )

    def _do_gemini(self, raw_model: str, method: str) -> None:
        if not self._authorized():
            self._send(
                401,
                gemini_error(401, "API key not valid. Please pass a valid API key."),
            )
            return

        model = normalize_model(raw_model)
        if model not in EMBED_MODELS:
            self._send(
                404,
                gemini_error(
                    404,
                    f"models/{model} is not found for API version v1beta, "
                    f"or is not supported for {method}. "
                    "Call GET /v1beta/models to list available models.",
                ),
            )
            return

        body = self._read_json()
        if body is None:
            self._send(
                400,
                gemini_error(400, "Invalid JSON payload received. Unable to parse request body."),
            )
            return

        try:
            if method == "countTokens":
                self._send(200, count_tokens_response(self._contents_text(body)))
                return

            if method == "embedContent":
                req = parse_embed_content_request(body, model)
                result = self.client.embed(
                    req["text"],
                    model=model,
                    output_dimensionality=req["dim"],
                    task_type=req["task_type"],
                    title=req["title"],
                )
                self._send(200, result.as_gemini_single())
                return

            # batchEmbedContents：每个 request 可以带不同的 taskType/title/dim。
            # 不同变体不能合进同一个上游 batch，先按变体分组，再按原序还原。
            reqs = parse_batch_embed_requests(body, model)
            groups: dict[tuple, list[int]] = {}
            for i, r in enumerate(reqs):
                groups.setdefault((r["task_type"], r["title"], r["dim"]), []).append(i)
            vectors: list[list[float]] = [[] for _ in reqs]
            for (tt, title, dim), idxs in groups.items():
                res = self.client.embed(
                    [reqs[i]["text"] for i in idxs],
                    model=model,
                    output_dimensionality=dim,
                    task_type=tt,
                    title=title,
                )
                for j, i in enumerate(idxs):
                    vectors[i] = res.vectors[j]
            self._send(200, {"embeddings": [{"values": v} for v in vectors]})
        except ValueError as exc:
            self._send(400, gemini_error(400, str(exc)))
        except Exception as exc:  # noqa: BLE001
            self._gemini_upstream_error(exc)

    def _do_embed(self) -> None:
        if not self._authorized():
            self._send(401, {"error": {"message": "invalid api key", "type": "unauthorized"}})
            return
        body = self._read_json()
        if body is None:
            self._send(400, {"error": {"message": "invalid JSON body", "type": "invalid_request"}})
            return

        raw_input = body.get("input")
        if isinstance(raw_input, str):
            texts: list[str] = [raw_input]
        elif isinstance(raw_input, list) and all(isinstance(x, str) for x in raw_input):
            texts = list(raw_input)
        else:
            self._send(
                400,
                {"error": {"message": "input 必须是字符串或字符串数组", "type": "invalid_request"}},
            )
            return
        if not texts:
            self._send(400, {"error": {"message": "input 不能为空", "type": "invalid_request"}})
            return

        model = body.get("model") or self.settings.model
        if model not in EMBED_MODELS:
            # 允许 OpenAI 风格别名映射到默认模型
            model = self.settings.model
        dims = body.get("dimensions") or body.get("outputDimensionality")
        if dims is not None:
            # 只允许 3072 维；其它维度直接 400，不做静默降级。
            try:
                dims = check_dim(dims)
            except ValueError as exc:
                self._send(
                    400,
                    {"error": {"message": str(exc), "type": "invalid_request"}},
                )
                return

        try:
            result = self.client.embed(
                texts,
                model=model,
                output_dimensionality=dims,
            )
        except Exception as exc:  # noqa: BLE001
            code, info, hdrs = self._upstream_error_detail(exc)
            err_body: dict[str, Any] = {"message": info["message"], "type": info["type"]}
            if info["hint"]:
                err_body["hint"] = info["hint"]
            self._send(code, {"error": err_body}, headers=hdrs or None)
            return

        self._send(200, result.as_openai(model=model))


class _ThreadingHTTPServer(ThreadingHTTPServer):
    """必须用类属性设置 backlog。

    坑：``TCPServer.__init__`` 内部就会调 ``server_bind()`` → ``socket.listen(
    self.request_queue_size)``。如果像以前那样在实例化之后再赋
    ``srv.request_queue_size = 512``，listen 早已用默认值 5 完成，等于没设。
    实测 16 并发起 p95 就从 40ms 跳到 1036ms（SYN 被丢后 1s 重传）。
    """

    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 512


def make_server(settings: Settings, client: EmbeddingClient) -> ThreadingHTTPServer:
    sem = threading.BoundedSemaphore(max(1, int(getattr(settings, "max_inflight", 128))))
    handler = type(
        "PaygemHandler",
        (_Handler,),
        {"settings": settings, "client": client, "_sem": sem},
    )
    return _ThreadingHTTPServer((settings.host, settings.port), handler)


def serve(settings: Settings, client: EmbeddingClient | None = None) -> None:
    client = client or EmbeddingClient(settings)
    srv = make_server(settings, client)
    snap = client.pool.snapshot()
    print(
        f"[paygem] listening on http://{settings.host}:{settings.port} "
        f"| model={settings.model} | channels={len(client.pool)} "
        f"| total_concurrency={snap['total_concurrency']}",
        flush=True,
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.shutdown()
        srv.server_close()
