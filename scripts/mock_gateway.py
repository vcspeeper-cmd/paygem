#!/usr/bin/env python3
"""Mock Gemini embedding 网关（用于压测 paygem 的 HTTP/缓存/去重/并发层）。

为什么需要它
------------
真实网关要求先开 MPP session（押金 0.25 USDT + SOL rent），压测会烧钱且
受链上状态影响。这个 mock 只模拟"已开 session 后的 200 响应"，配合
``PAYGEM_DIRECT=1`` 就能把 paygem 的服务端能力压到极限，完全隔离支付链路。

返回结构与真实网关一致：
  POST .../gemini-embedding-2:embedContent      -> {"embedding": {"values": [...]}}
  POST .../gemini-embedding-2:batchEmbedContents -> {"embeddings": [{"values": [...]}, ...]}

用法：
    python3 scripts/mock_gateway.py --port 8895 --dim 3072
    PAYGEM_DIRECT=1 PAYGEM_GATEWAY=http://127.0.0.1:8895 PAYGEM_PORT=8793 \
        python3 -m paygem.cli serve
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ARGS: argparse.Namespace

# 上游请求计数（用于验证批聚合把 N 次上游调用压成 M 次）
_COUNT_LOCK = threading.Lock()
_COUNT = {"requests": 0, "texts": 0}


def _vec(seed: int, dim: int) -> list[float]:
    """确定性伪随机向量（LCG，避免依赖 random 的全局状态）。"""
    x = (seed & 0x7FFFFFFF) or 1
    out = [0.0] * dim
    for i in range(dim):
        x = (x * 1103515245 + 12345) & 0x7FFFFFFF
        out[i] = round(x / 0x3FFFFFFF - 1.0, 6)
    return out


def _seed_of(text: str) -> int:
    h = 2166136261
    for ch in text.encode("utf-8"):
        h = ((h ^ ch) * 16777619) & 0xFFFFFFFF
    return h


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self) -> None:
        super().setup()
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    def log_message(self, *args) -> None:  # noqa: D401
        pass

    def do_POST(self) -> None:  # noqa: N802
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b"{}"
        try:
            body = json.loads(raw)
        except Exception:
            self._send(400, {"error": {"message": "bad json"}})
            return

        # 模拟真实上游的固定开销：402 挑战 + 链上 session open + 推理 ≈ 700ms。
        # 这是 paygem 真正要压的东西 —— 每次上游 HTTP 请求都要付一次。
        if ARGS.latency_ms > 0:
            time.sleep(ARGS.latency_ms / 1000.0)

        if "requests" in body:
            embs = []
            for r in body["requests"]:
                text = ""
                try:
                    text = r["content"]["parts"][0]["text"]
                except Exception:
                    pass
                embs.append({"values": _vec(_seed_of(text), ARGS.dim)})
            with _COUNT_LOCK:
                _COUNT["requests"] += 1
                _COUNT["texts"] += len(embs)
            self._send(200, {"embeddings": embs})
            return

        text = ""
        try:
            text = body["content"]["parts"][0]["text"]
        except Exception:
            pass
        with _COUNT_LOCK:
            _COUNT["requests"] += 1
            _COUNT["texts"] += 1
        self._send(200, {"embedding": {"values": _vec(_seed_of(text), ARGS.dim)}})

    def do_GET(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] == "/__stats":
            with _COUNT_LOCK:
                snap = dict(_COUNT)
            self._send(200, snap)
            return
        self._send(200, {"ok": True, "mock": "gemini-embedding", "dim": ARGS.dim})

    def _send(self, code: int, payload: dict) -> None:
        b = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 1024


def main() -> int:
    global ARGS
    p = argparse.ArgumentParser(description="Mock Gemini embedding gateway")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8895)
    p.add_argument("--dim", type=int, default=3072)
    p.add_argument(
        "--latency-ms",
        type=float,
        default=0.0,
        help="每次上游请求的固定延迟，模拟 402+链上 session open+推理的真实开销",
    )
    ARGS = p.parse_args()
    print(
        f"mock gemini gateway on http://{ARGS.host}:{ARGS.port} "
        f"dim={ARGS.dim} latency={ARGS.latency_ms:.0f}ms",
        flush=True,
    )
    with Server((ARGS.host, ARGS.port), Handler) as srv:
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
