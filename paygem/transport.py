"""传输层：通过 pay.sh 官方 CLI 完成 MPP 402 握手并取回响应。

为什么用子进程
--------------
MPP session 的签名/开通道/凭证续签由官方 ``pay`` 二进制负责（Solana 支付通道
程序 CHNLxYvVA28MJP9PrFuDXccuoGXAx7jBacfLEkahyGsX）。自己重写等于重写整个
支付栈，且极易在协议升级时静默失效（0.26.0 → 0.30.0 就改过 session 字段名）。
因此这里只做"高并发地驱动官方二进制"。

两种模式
--------
* ``pay`` 模式（默认）：``pay fetch --from <account> -X POST <url> --body <json>``
* ``direct`` 模式（``PAYGEM_DIRECT=1``）：直连网关，仅用于离线单测/诊断。
"""
from __future__ import annotations

import http.client
import json
import os
import queue
import re
import shutil
import socket
import subprocess
import threading
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any


class PayTransportError(RuntimeError):
    """pay CLI 调用失败（含支付被拒、余额不足、协议不匹配）。

    ``kind`` 用于把"确定性失败"和"临时故障"区分开：

    * ``kind="payment"`` —— 链上模拟/押金/余额类确定性失败。重试无意义，
      也不该把通道判成不健康（通道本身是好的，是钱不够）。调用方应快速
      失败并返回 402，而不是让每个请求烧掉几十秒。
    * ``kind="transport"`` —— 网络/超时类，可重试。
    """

    def __init__(
        self,
        message: str,
        *,
        retryable: bool = False,
        raw: str = "",
        kind: str = "",
    ):
        super().__init__(message)
        self.retryable = retryable
        self.raw = raw
        self.kind = kind


@dataclass
class TransportResult:
    payload: Any
    latency_ms: float
    channel: str
    raw_stdout: str = ""


_RETRYABLE_HINTS = (
    "timeout",
    "timed out",
    "connection reset",
    "temporarily unavailable",
    "502",
    "503",
    "504",
    "rate limit",
    "too many requests",
)


def _looks_retryable(text: str) -> bool:
    low = text.lower()
    return any(h in low for h in _RETRYABLE_HINTS)


# 确定性支付失败：重试无用，且与通道健康无关（通道好好的，是钱/协议的问题）。
# 实测：一旦这类失败被当成"通道故障"，通道会进入 5s→10s→20s→40s 的指数冷却，
# 后续每个请求都要在 pool.acquire 里干等 30s 才返回 502 —— 128 并发直接雪崩。
_PAYMENT_FAULT_HINTS = (
    "failed simulation",
    "session open failed",
    "payment rejected by verifier",
    "invalidpayertokenaccount",
    "insufficient funds",
)

# MPP 链上指令错误码：真实格式是 ``InstructionError: [0, {"Custom": 1}]``
# （key 无引号包裹、冒号后带空格），所以不能用固定子串匹配。
# 兼容 ``Custom:1`` / ``Custom: 1`` / ``"custom" : 58`` 等变体。
_PAYMENT_FAULT_RE = re.compile(
    r"""["']?custom["']?\s*:\s*(?:1|58)\b
      | invalidpayertokenaccount
      | insufficient\s+funds
      | failed\s+simulation
      | session\s+open\s+failed
      | payment\s+rejected\s+by\s+verifier
    """,
    re.I | re.X,
)


# 容量类：上游 402 代理明确告知「session 池暂无可用容量」（池空 + 扩容退避中）。
# 同一秒内重试必然还是 503，指数退避重试纯属浪费 —— 应快速失败，把
# Retry-After 透传给客户端，让调用方自己决定何时再来。
_CAPACITY_HINTS = (
    "session_pool_exhausted",
    "session 池暂无可用容量",
)


def _classify(text: str) -> str:
    """把错误文本归类为 ``capacity`` / ``payment`` / ``transport`` / ``""``。"""
    low = (text or "").lower()
    if any(h in low for h in _CAPACITY_HINTS):
        return "capacity"
    if _PAYMENT_FAULT_RE.search(text or ""):
        return "payment"
    if any(h in low for h in _PAYMENT_FAULT_HINTS):
        return "payment"
    if _looks_retryable(text):
        return "transport"
    return ""


class _NDHTTPConnection(http.client.HTTPConnection):
    """关掉 Nagle。

    连接池复用后，小请求 + 对端 delayed ACK 会稳定撞上 40ms 惩罚
    （实测 1 并发 p50 从 5ms 涨到 48ms）。设 TCP_NODELAY 即可消除。
    """

    def connect(self) -> None:  # noqa: D401
        super().connect()
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


class _NDHTTPSConnection(http.client.HTTPSConnection):
    def connect(self) -> None:  # noqa: D401
        super().connect()
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


class _ConnPool:
    """极简 HTTP(S) 连接池（供 direct 模式复用 TCP/TLS 连接）。"""

    def __init__(self, max_size: int = 64) -> None:
        self.max_size = max(1, max_size)
        self._q: "queue.LifoQueue[http.client.HTTPConnection]" = queue.LifoQueue()
        self._lock = threading.Lock()
        self._size = 0

    def acquire(
        self, scheme: str, host: str, port: int, timeout: float
    ) -> tuple[http.client.HTTPConnection, bool]:
        while True:
            try:
                conn = self._q.get_nowait()
            except queue.Empty:
                with self._lock:
                    self._size += 1
                cls = _NDHTTPSConnection if scheme == "https" else _NDHTTPConnection
                conn = cls(host, port, timeout=timeout)
                conn._pg_key = (scheme, host, port)  # type: ignore[attr-defined]
                return conn, False
            with self._lock:
                self._size -= 1
            if getattr(conn, "_pg_key", None) == (scheme, host, port) and conn.sock is not None:
                return conn, True
            try:
                conn.close()
            except Exception:
                pass

    def release(self, conn: http.client.HTTPConnection) -> None:
        if conn.sock is None:
            return
        with self._lock:
            over = self._size >= self.max_size
            if not over:
                self._size += 1
        if over:
            try:
                conn.close()
            except Exception:
                pass
            return
        self._q.put(conn)


_DIRECT_POOL = _ConnPool(64)


class PayTransport:
    """把 HTTP 请求交给 ``pay`` 二进制代付并返回解析后的 JSON。"""

    def __init__(
        self,
        pay_bin: str,
        gateway: str,
        timeout_s: float = 180.0,
        direct: bool | None = None,
        rpc_url: str = "",
    ):
        self.pay_bin = pay_bin
        self.gateway = gateway.rstrip("/")
        self.timeout_s = timeout_s
        if direct is None:
            direct = os.environ.get("PAYGEM_DIRECT", "") in ("1", "true", "yes")
        self.direct = direct
        # 传输模式：
        #   pay    —— 每次 spawn `pay fetch`（默认，最保守）
        #   direct —— 纯 HTTP，不 spawn 子进程（无支付能力，仅供诊断）
        #   auto   —— direct 优先；收到 402（session 凭证缺失/失效）时自动回退
        #             pay 开一次 session。配合代理侧的凭证注入，稳态下零子进程、
        #             零链上交易；凭证失效时仍能自愈。
        mode = (os.environ.get("PAYGEM_TRANSPORT") or "").strip().lower()
        if mode not in ("pay", "direct", "auto"):
            mode = "direct" if direct else "pay"
        self.mode = mode
        if self.mode in ("pay", "auto") and not shutil.which(pay_bin) and not os.path.isfile(pay_bin):
            raise PayTransportError(f"找不到 pay 二进制: {pay_bin}")

        # 子进程环境只构造一次（每次请求都复制 os.environ 是纯浪费）。
        # RPC 注入很关键：pay CLI 每次 fetch 都会查 session 状态，默认 RPC 可能
        # 是 119ms 的 publicnode，换成 8~38ms 的节点能直接省掉上百毫秒。
        env = {**os.environ, "NO_COLOR": "1", "PAY_NO_TUI": "1"}
        rpc = (rpc_url or os.environ.get("PAYGEM_RPC_URL") or "").strip()
        if rpc:
            env.setdefault("PAY_RPC_URL", rpc)
            env.setdefault("PAY_MAINNET_RPC_URL", rpc)
        self._env = env

    # ------------------------------------------------------------------
    def post(self, path: str, body: dict, account: str) -> TransportResult:
        url = f"{self.gateway}{path}"
        raw_body = json.dumps(body, separators=(",", ":"), ensure_ascii=False)
        t0 = time.perf_counter()
        if self.mode == "direct":
            payload, stdout, status = self._direct_post(url, raw_body)
            if status >= 400:
                self._raise_upstream(status, payload)
        elif self.mode == "auto":
            payload, stdout, status = self._direct_post(url, raw_body)
            if status == 402:
                # session 凭证缺失或失效：回退官方 CLI 开一次 session，
                # 代理侧会捕获新凭证供后续请求复用。
                payload, stdout = self._pay_post(url, raw_body, account)
            elif status >= 400:
                # 关键：非 402 的 4xx/5xx 必须当成错误抛出并分类，
                # 不能当正常 payload 交给 parse_embeddings（那会退化成
                # 一个无 kind 的 GeminiError → 被当成可重试 → 重试 4 次）。
                self._raise_upstream(status, payload)
        else:
            payload, stdout = self._pay_post(url, raw_body, account)
        return TransportResult(
            payload=payload,
            latency_ms=(time.perf_counter() - t0) * 1000.0,
            channel=account,
            raw_stdout=stdout,
        )

    @staticmethod
    def _raise_upstream(status: int, payload: Any) -> None:
        """把上游非 2xx 响应转成带 kind 的 :class:`PayTransportError`。"""
        err = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(err, dict):
            msg = str(err.get("message") or err)[:400]
        elif err:
            msg = str(err)[:400]
        else:
            msg = str(payload)[:400]
        text = f"{status} {msg}"
        kind = _classify(text)
        raise PayTransportError(
            f"gateway error: {msg}",
            retryable=(kind == "transport"),
            raw=text,
            kind=kind,
        )

    # ------------------------------------------------------------------
    def _pay_post(self, url: str, raw_body: str, account: str) -> tuple[Any, str]:
        cmd = [
            self.pay_bin,
            "fetch",
            "--from",
            account,
            "-X",
            "POST",
            url,
            "--body",
            raw_body,
            "--content-type",
            "application/json",
        ]
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.timeout_s,
                env=self._env,
                stdin=subprocess.DEVNULL,
                close_fds=True,
            )
        except subprocess.TimeoutExpired as exc:
            raise PayTransportError(f"pay fetch 超时 {self.timeout_s}s", retryable=True) from exc

        out = (proc.stdout or "").strip()
        err = (proc.stderr or "").strip()
        blob = out or err

        payload = _try_json(blob)
        if payload is None:
            msg = (err or out or f"exit={proc.returncode}")[:400]
            kind = _classify(msg)
            raise PayTransportError(
                f"pay fetch 无 JSON 响应: {msg}",
                retryable=(kind == "transport"),
                raw=msg,
                kind=kind,
            )

        if isinstance(payload, dict) and "error" in payload:
            e = payload["error"]
            msg = e.get("message") if isinstance(e, dict) else str(e)
            kind = _classify(str(msg))
            raise PayTransportError(
                f"payment/gateway error: {msg}",
                retryable=(kind == "transport"),
                raw=str(msg),
                kind=kind,
            )

        return payload, out

    def _direct_post(self, url: str, raw_body: str) -> tuple[Any, str, int]:
        """直连模式（诊断/压测用）：带连接池的 HTTP 客户端。

        旧实现每次 ``urllib.request.urlopen`` 都新建 TCP 连接，32 并发时
        socket 创建 + GIL 争抢会自己把自己压死，测不出服务端真实上限。
        """
        parts = urllib.parse.urlsplit(url)
        scheme = parts.scheme or "http"
        host = parts.hostname or "127.0.0.1"
        port = parts.port or (443 if scheme == "https" else 80)
        target = parts.path + (("?" + parts.query) if parts.query else "")

        body = raw_body.encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "paygem/0.1"}

        last_exc: Exception | None = None
        for attempt in range(2):
            conn, _reused = _DIRECT_POOL.acquire(scheme, host, port, self.timeout_s)
            try:
                conn.request("POST", target, body=body, headers=headers)
                resp = conn.getresponse()
                text = resp.read().decode("utf-8", "replace")
                status = resp.status
                _DIRECT_POOL.release(conn)
                if status >= 400:
                    payload = _try_json(text) or {"error": {"message": text[:300]}}
                    return payload, text, status
                return json.loads(text), text, status
            except (http.client.HTTPException, OSError, ValueError) as exc:
                last_exc = exc
                try:
                    conn.close()
                except Exception:
                    pass
                if attempt == 0:
                    continue
        raise PayTransportError(f"direct POST 失败: {last_exc}", retryable=True) from last_exc


def _try_json(text: str):
    text = (text or "").strip()
    if not text:
        return None
    try:
        return json.loads(text)
    except Exception:
        pass
    # pay CLI 偶尔会在 JSON 前后打印日志行，取第一个 { 到最后一个 }
    start, end = text.find("{"), text.rfind("}")
    if start >= 0 and end > start:
        try:
            return json.loads(text[start : end + 1])
        except Exception:
            return None
    return None
