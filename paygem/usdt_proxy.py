#!/usr/bin/env python3
"""USDT-only MPP challenge 过滤代理（keep-alive 版）。

背景
----
pay.sh 网关在 402 响应里会一次性下发多条 ``www-authenticate`` 挑战，覆盖
USDC / USDT / PYUSD / CASH / ... 等多个稳定币。``pay`` CLI（0.30.0）在选择
挑战时固定取第一条（USDC），完全不看钱包实际持有哪种币。于是当钱包里只有
USDT 时，pay CLI 会去构造 USDC 的 ``payer_token_account``，链上模拟直接返回
``Custom: 58``（``InvalidPayerTokenAccount``），session 永远开不起来。

本代理把 402 响应里的挑战列表过滤成"只剩我们指定的币种"，这样 pay CLI 别无
选择，只能按我们持有的币种开 session。零链上成本、零私钥暴露。

性能设计（v2）
-------------
1. **全局 SSLContext 单例**：``ssl.create_default_context()`` 每次要重新加载
   CA bundle（实测 ~10ms），旧版每请求都调一次。
2. **上游 TLS 连接池 + keep-alive**：旧版用 ``urllib.request.urlopen``，每次
   请求都重做 TCP+TLS 握手（实测到网关 ~130ms/次，一次 pay fetch 会发两次
   请求 → 白烧 ~260ms）。现在按 (host, port) 复用 ``http.client.HTTPSConnection``，
   复用后第二次请求只剩 HTTP 往返。
3. **连接失效自愈**：复用连接若已被对端关闭，自动重连并重试一次。

用法
----
    python3 -m paygem.usdt_proxy --port 8897 \
        --upstream https://generativelanguage.google.gateway-402.com \
        --mint Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB

然后把 paygem 的 ``gateway`` 指向 ``http://127.0.0.1:8897``。
"""

from __future__ import annotations

import argparse
import base64
import http.client
import http.server
import json
import os
import queue
import re
import signal
import socket
import socketserver
import ssl
import sys
import threading
import time
import urllib.parse

# 常用稳定币 mint（便于 --mint 传别名）
MINT_ALIASES = {
    "usdc": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "usdt": "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
    "pyusd": "2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo",
    "cash": "CASHx9KJUStyftLFWGvEVf59SGeG9sh5FfcnZMVPCASH",
}

_REQ_RE = re.compile(r'request="([^"]+)"')

ARGS: argparse.Namespace
_SSL_CTX: ssl.SSLContext
_POOL: "queue.LifoQueue[http.client.HTTPSConnection]" = queue.LifoQueue()
_POOL_MAX = 64
_POOL_LOCK = threading.Lock()
_POOL_SIZE = 0
_STATS = {
    "req": 0,
    "reuse": 0,
    "fresh": 0,
    "retry": 0,
    "sess_hit": 0,
    "sess_miss": 0,
    "sess_capture": 0,
    "sess_queue": 0,
    "sess_grow": 0,
    "sess_drop": 0,
}
_STATS_LOCK = threading.Lock()

# ---------------------------------------------------------------------------
# MPP session 凭证缓存
#
# 网关的 session ledger 是活的：一次 ``open`` 之后，把当时那条
# ``Authorization: Payment <b64>`` 原样重放，网关就按已有 channel 计费，
# 不再下发 402、不再开新 channel、不产生链上交易。
#
# 但 ``pay fetch`` 是一次性进程，凭证随进程消失 —— 于是每个请求都要重新
# open（随机 salt + 随机 session key），押金被反复锁死在链上。
#
# 这里把凭证按 (method, path) 落盘缓存：后续请求在发出前注入，网关直接
# 返回 200。凭证过期时网关回 402，自动失效并让 pay 重新 open 一次。
# ---------------------------------------------------------------------------
def _default_session_file() -> str:
    """凭证落盘位置：优先系统级目录，不可写则回退用户目录。

    为什么必须回退：pip 安装的用户大概率不是 root，``/var/lib/paygem`` 建不出来。
    写不进去不会崩，但每次请求都要重新 open（押金被反复锁在链上），必须让用户能用。
    """
    env = os.environ.get("PAYGEM_SESSION_FILE")
    if env:
        return env
    cand = "/var/lib/paygem/session-cache.json"
    d = os.path.dirname(cand)
    try:
        os.makedirs(d, exist_ok=True)
        if os.access(d, os.W_OK):
            return cand
    except OSError:
        pass
    base = os.environ.get("XDG_STATE_HOME") or os.path.join(
        os.path.expanduser("~"), ".local", "state"
    )
    return os.path.join(base, "paygem", "session-cache.json")


SESSION_FILE = _default_session_file()
# 网关 idle 超时最短 300s（challenge.idleTimeoutOptionsSeconds[0]）。本地 TTL 取
# 280s：既贴着网关窗口（4 session 池不会因为 4 分钟空档就全量重开），又严格
# 短于 300s —— 保证绝不会拿已被 settle 的凭证去打网关（那种情况网关要回溯链上
# 状态，实测会卡满 180s 超时）。
SESSION_TTL_S = float(os.environ.get("PAYGEM_SESSION_TTL_S", "280"))
#
# 池化：同一个 (method, path) 下并存 N 条凭证，每条绑定一个独立 channel。
# 网关对**单条** session 严格串行（并发打同一条会回 402
# session_capacity_reserved），但不同 channel 之间互不影响。
#
# ⚠ 池规模是**配置驱动**的，不硬编码：
#   min = 基线（饱和时优先补到这么多）
#   max = 上限（受自由 USDT / 0.25 与网关承受力约束）
# 增长由「饱和」触发：所有凭证都在忙时才放行一条未认证请求，让上游 402 →
# pay 开新 session → 捕获进池。开不出来（押金不足）就退避 GROW_BACKOFF_S。
# 配置来源：paygem.json 的 "session_pool" 块，CLI 参数可覆盖。
_SESSION_CACHE: dict[str, list[dict]] = {}
_SESSION_LOCK = threading.Lock()

SESSION_POOL_MIN = 4
SESSION_POOL_MAX = 8
GROW_BACKOFF_S = 60.0
GROW_SETTLE_S = 20.0
GROW_MAX_FAILS = 2

# 安全护栏（不是池规模本身）：每条 session 押 0.25 USDT，配置写错一个 0
# 就是几十 USDT 被锁。上限本身可配（PAYGEM_SESSION_POOL_CEIL），
# 但超过它的 max 一律钳住，绝不静默接受。
SESSION_POOL_CEIL = int(os.environ.get("PAYGEM_SESSION_POOL_CEIL", "64") or 64)

# 池规模的最终生效来源（用于启动日志，避免"永远显示 json"的误导）
_POOL_SRC = "default"

# 每个 key 的扩容状态
_GROW_INFLIGHT: dict[str, int] = {}          # 已放行、尚未回来的未认证请求数
_GROW_BLOCKED_UNTIL: dict[str, float] = {}   # 扩容失败后的退避截止时间
_GROW_WATCH: dict[str, tuple[float, int]] = {}   # key -> (校验时刻, 放行时池大小)
# 连续扩容失败次数：达到 GROW_MAX_FAILS 才退避。
# 为什么不用「观察窗口内池没长大」判定：一次 open 失败后请求立刻返回，
# 窗口内任何新请求都会被误判成「还没结算」，从而反复去撞链上。
_GROW_FAILURES: dict[str, int] = {}


def _apply_pool_size(lo, hi, src: str) -> bool:
    """校验并应用**一层**池规模设置；非法则整层拒绝（保持上一层结果）。

    为什么必须整层拒绝而不是"修正"：``{min: 99, max: 1}`` 这种笔误如果被
    宽容成 ``99/99``，就是 24.75 USDT 押金被锁死。宁可不生效并大声报警，
    也不能静默放行一个危险值。
    """
    global SESSION_POOL_MIN, SESSION_POOL_MAX, _POOL_SRC
    if lo is None and hi is None:
        # 这一层什么都没给（例如 CLI 没传 --session-pool-*）：
        # 不是"生效来源"，不要污染 _POOL_SRC 的溯源信息。
        return True
    try:
        lo_i = SESSION_POOL_MIN if lo is None else int(lo)
        hi_i = SESSION_POOL_MAX if hi is None else int(hi)
    except (TypeError, ValueError) as exc:
        _log(f"[session] {src} 池规模非法（{exc}），整层忽略")
        return False
    if lo_i < 1 or hi_i < 1:
        _log(f"[session] {src} 池规模非法（min={lo_i} max={hi_i}），整层忽略")
        return False
    if hi_i > SESSION_POOL_CEIL:
        _log(f"[session] {src} max={hi_i} 超过安全上限 {SESSION_POOL_CEIL}，钳到上限")
        hi_i = SESSION_POOL_CEIL
    if hi_i < lo_i:
        # max 是**资金护栏**（每条 0.25 USDT），矛盾时永远优先满足 max。
        if lo is None:
            _log(f"[session] {src} 只给了 max={hi_i} < 当前 min={lo_i}，min 降到 max")
            lo_i = hi_i
        elif hi is None:
            _log(f"[session] {src} 只给了 min={lo_i} > 当前 max={hi_i}，max 提到 min")
            hi_i = lo_i
        else:
            _log(f"[session] {src} min={lo_i} > max={hi_i} 自相矛盾，整层忽略")
            return False
    if lo_i > SESSION_POOL_CEIL:
        _log(
            f"[session] {src} min={lo_i} 超过安全上限 {SESSION_POOL_CEIL}"
            f"（≈{lo_i * 0.25:.2f} USDT 押金），整层忽略"
        )
        return False
    SESSION_POOL_MIN, SESSION_POOL_MAX = lo_i, hi_i
    _POOL_SRC = src
    return True


def _apply_pool_cfg(cfg: dict | None, src: str = "config") -> None:
    """从 paygem.json 的 session_pool 块装载池规模（缺省值保持不变）。"""
    global GROW_BACKOFF_S, GROW_SETTLE_S, GROW_MAX_FAILS
    if not isinstance(cfg, dict):
        return
    _apply_pool_size(cfg.get("min"), cfg.get("max"), src)
    for name, attr, floor, cast in (
        ("grow_backoff_s", "GROW_BACKOFF_S", 1.0, float),
        ("grow_settle_s", "GROW_SETTLE_S", 1.0, float),
        ("grow_max_fails", "GROW_MAX_FAILS", 1, int),
    ):
        if name not in cfg:
            continue
        try:
            val = max(floor, cast(cfg[name]))
        except (TypeError, ValueError) as exc:
            _log(f"[session] {src} {name}={cfg[name]!r} 非法（{exc}），沿用 {globals()[attr]}")
            continue
        globals()[attr] = val


def _chan_of(auth: str) -> str:
    """从凭证里解出 channelId 前 12 位，仅用于日志/统计。"""
    try:
        tok = auth.split(" ", 1)[1]
        pad = tok + "=" * (-len(tok) % 4)
        payload = json.loads(base64.urlsafe_b64decode(pad)).get("payload") or {}
        return str(payload.get("channelId", ""))[:12]
    except Exception:  # noqa: BLE001
        return "?"


def _session_load() -> None:
    try:
        with open(SESSION_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            return
        now = time.time()
        kept = 0
        for k, v in data.items():
            items = v if isinstance(v, list) else [v]
            pool: list[dict] = []
            for it in items:
                # 兼容旧格式（纯字符串）：视为已过期，重新开一次
                if isinstance(it, str):
                    continue
                if not isinstance(it, dict) or not isinstance(it.get("auth"), str):
                    continue
                ts = float(it.get("ts") or 0)
                if now - ts > SESSION_TTL_S:
                    continue
                if any(p["auth"] == it["auth"] for p in pool):
                    continue
                pool.append(
                    {
                        "auth": it["auth"],
                        "ts": ts,
                        "ch": it.get("ch") or _chan_of(it["auth"]),
                        "lock": threading.Lock(),
                    }
                )
            if pool:
                _SESSION_CACHE[k] = pool[:SESSION_POOL_MAX]
                kept += len(_SESSION_CACHE[k])
        if kept:
            _log(
                f"[session] 载入 {kept} 条有效凭证 / {len(_SESSION_CACHE)} key "
                f"(ttl={SESSION_TTL_S:.0f}s pool_max={SESSION_POOL_MAX})"
            )
    except FileNotFoundError:
        pass
    except Exception as exc:  # noqa: BLE001
        _log(f"[session] 读取缓存失败: {exc}")


def _session_save() -> None:
    try:
        os.makedirs(os.path.dirname(SESSION_FILE), exist_ok=True)
        snap = {
            k: [{"auth": e["auth"], "ts": e["ts"], "ch": e.get("ch", "")} for e in v]
            for k, v in _SESSION_CACHE.items()
            if v
        }
        tmp = SESSION_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(snap, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, SESSION_FILE)
    except Exception as exc:  # noqa: BLE001
        _log(f"[session] 写入缓存失败: {exc}")


def _pool_pick(key: str, now: float) -> tuple[dict | None, bool, bool]:
    """从池里取一条凭证。

    返回 ``(entry, queued, grow)``：
      * ``entry`` 非空 → 已**持有该条目的锁**，调用方用完必须 release
      * ``grow=True``  → 池里没有可用条目，调用方应走未认证路径让上游 402、
        由 ``pay`` 开新 session；用完必须调 :func:`_pool_grow_done`
      * ``queued=True``→ 池满且全忙，已阻塞在 LRU 条目上（纯排队）

    扩容策略（不硬编码数量）：空闲条目优先；全忙时只要
    ``len(pool) + inflight < SESSION_POOL_MAX`` 且不在退避期就放行一条去开新
    session。开不出来（押金不足）会在 ``GROW_SETTLE_S`` 后被检测到并退避
    ``GROW_BACKOFF_S``，避免每个请求都去撞一次失败的链上交易。
    """
    with _SESSION_LOCK:
        pool = _SESSION_CACHE.get(key) or []
        alive = [e for e in pool if now - e["ts"] <= SESSION_TTL_S]
        if len(alive) != len(pool):
            if alive:
                _SESSION_CACHE[key] = alive
            else:
                _SESSION_CACHE.pop(key, None)
            _session_save()
            _log(f"[session] 本地过期丢弃 {len(pool) - len(alive)} 条 ({key})")
            pool = alive

        # 扩容结果校验：观察窗口到点还没长出凭证 → 记一次失败
        watch = _GROW_WATCH.get(key)
        if watch is not None and now >= watch[0]:
            _GROW_WATCH.pop(key, None)
            if len(pool) <= watch[1]:
                _GROW_FAILURES[key] = _GROW_FAILURES.get(key, 0) + 1
                if _GROW_FAILURES[key] >= GROW_MAX_FAILS:
                    _GROW_BLOCKED_UNTIL[key] = now + GROW_BACKOFF_S
                    _log(
                        f"[session] 扩容连续失败 {_GROW_FAILURES[key]} 次"
                        f"（池 {len(pool)}/{watch[1]}），退避 {GROW_BACKOFF_S:.0f}s ({key})"
                    )
            watch = None

        # 1) 优先拿空闲的（LRU 顺序，让各 channel 的 idle 计时均匀消耗）
        for e in sorted(pool, key=lambda x: x["ts"]):
            if e["lock"].acquire(blocking=False):
                return e, False, False

        # 2) 全忙或池空 → 判断能否扩容
        inflight = _GROW_INFLIGHT.get(key, 0)
        blocked_until = _GROW_BLOCKED_UNTIL.get(key, 0.0)
        if blocked_until and now >= blocked_until:
            # 退避期满 → 清零失败计数，给扩容一次干净的重试机会。
            # 不清零会导致 fails >= GROW_MAX_FAILS 永久成立，池从此再也长不大。
            _GROW_BLOCKED_UNTIL.pop(key, None)
            _GROW_FAILURES.pop(key, None)
            _log(f"[session] 扩容退避期满，重置失败计数 ({key})")
            blocked_until = 0.0
        blocked = now < blocked_until
        total = len(pool) + inflight
        fails = _GROW_FAILURES.get(key, 0)
        if (not blocked) and fails < GROW_MAX_FAILS and total < SESSION_POOL_MAX:
            # 低于基线：允许并发扩容（冷启动/凭证集中过期时快速补齐）
            # 已达基线：单飞渐进（inflight == 0 才放行），避免一次突发把
            #   max 条押金（0.25 USDT/条）全锁上。
            if len(pool) < SESSION_POOL_MIN or inflight == 0:
                _GROW_INFLIGHT[key] = inflight + 1
                if key not in _GROW_WATCH:
                    _GROW_WATCH[key] = (now + GROW_SETTLE_S, len(pool))
                return None, False, True
        if not pool:
            # 池空 + 扩容退避中 / 连续失败已达上限：快速失败。
            # 绝不能在这里无条件放行 —— 那会让每个请求都去撞一次
            # 注定失败的链上 open（~1.9s + Custom:1），把故障放大成雪崩。
            return None, False, False

        victim = min(pool, key=lambda x: x["ts"])
    victim["lock"].acquire()
    return victim, True, False


def _pool_grow_done(key: str) -> None:
    """一次扩容放行结束（无论上游返回什么）。"""
    with _SESSION_LOCK:
        n = _GROW_INFLIGHT.get(key, 0) - 1
        if n > 0:
            _GROW_INFLIGHT[key] = n
        else:
            _GROW_INFLIGHT.pop(key, None)

def _pool_add(key: str, auth: str, now: float) -> bool:
    """把一条新凭证收进池。返回是否新增（False = 已存在，仅刷新时间戳）。"""
    ch = _chan_of(auth)
    with _SESSION_LOCK:
        pool = _SESSION_CACHE.setdefault(key, [])
        for e in pool:
            if e["auth"] == auth:
                # 命中即续期（网关按 idle 计时，持续使用就不会被结算）。
                # 落盘只在时间戳漂移超过 30s 时做，避免每个请求一次 fsync。
                if now - e["ts"] > 30:
                    e["ts"] = now
                    _session_save()
                else:
                    e["ts"] = now
                return False
        if len(pool) >= SESSION_POOL_MAX:
            idle = [e for e in pool if not e["lock"].locked()]
            if not idle:
                # 全在忙：不淘汰，直接放弃这条（下次它会再被 open 一次）
                return False
            victim = min(idle, key=lambda x: x["ts"])
            pool.remove(victim)
            _log(f"[session] 池满淘汰 ch={victim.get('ch', '?')} ({key})")
        pool.append({"auth": auth, "ts": now, "ch": ch, "lock": threading.Lock()})
        # 扩容成功：清掉观察窗口与失败计数，避免被误判为失败退避
        _GROW_WATCH.pop(key, None)
        _GROW_FAILURES.pop(key, None)
        _session_save()
        return True


def _pool_drop(key: str, auth: str) -> bool:
    """凭证被网关拒绝（402）→ 从池里摘掉。"""
    with _SESSION_LOCK:
        pool = _SESSION_CACHE.get(key)
        if not pool:
            return False
        kept = [e for e in pool if e["auth"] != auth]
        if len(kept) == len(pool):
            return False
        if kept:
            _SESSION_CACHE[key] = kept
        else:
            _SESSION_CACHE.pop(key, None)
        _session_save()
        return True


def _decode_currency(token: str) -> str:
    """从 challenge 的 base64 request 里取出 currency 字段。"""
    try:
        pad = token + "=" * (-len(token) % 4)
        return json.loads(base64.b64decode(pad)).get("currency", "")
    except Exception:
        return ""


def _log(msg: str) -> None:
    print(msg, flush=True)


# ---------------------------------------------------------------------------
# 上游连接池
# ---------------------------------------------------------------------------
def _acquire(host: str, port: int, timeout: float) -> tuple[http.client.HTTPSConnection, bool]:
    """取一条到 (host, port) 的连接。返回 (conn, reused)。"""
    global _POOL_SIZE
    while True:
        try:
            conn = _POOL.get_nowait()
        except queue.Empty:
            with _POOL_LOCK:
                _POOL_SIZE += 1
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=_SSL_CTX), False
        with _POOL_LOCK:
            _POOL_SIZE -= 1
        if conn.host == host and conn.port == port and conn.sock is not None:
            return conn, True
        try:
            conn.close()
        except Exception:
            pass


def _release(conn: http.client.HTTPSConnection) -> None:
    global _POOL_SIZE
    if conn.sock is None:
        return
    with _POOL_LOCK:
        if _POOL_SIZE >= _POOL_MAX:
            too_many = True
        else:
            _POOL_SIZE += 1
            too_many = False
    if too_many:
        try:
            conn.close()
        except Exception:
            pass
        return
    _POOL.put(conn)


def _upstream_request(
    method: str, path: str, body: bytes, headers: dict[str, str]
) -> tuple[int, list[tuple[str, str]], bytes]:
    """带连接复用的上游请求。返回 (status, header_pairs, body)。"""
    u = ARGS._upstream_url
    host, port = u.hostname, u.port or (443 if u.scheme == "https" else 80)
    target = u.path.rstrip("/") + path

    last_exc: Exception | None = None
    for attempt in range(2):
        conn, reused = _acquire(host, port, ARGS.timeout)
        with _STATS_LOCK:
            _STATS["req"] += 1
            _STATS["reuse" if reused else "fresh"] += 1
            if attempt:
                _STATS["retry"] += 1
        try:
            try:
                if conn.sock is not None:
                    conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            conn.request(method, target, body=body or None, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            hdrs = resp.getheaders()
            _release(conn)
            return resp.status, hdrs, data
        except (http.client.HTTPException, OSError) as exc:
            last_exc = exc
            try:
                conn.close()
            except Exception:
                pass
            if attempt == 0:
                continue
    raise last_exc if last_exc else RuntimeError("upstream request failed")


# ---------------------------------------------------------------------------
class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self) -> None:
        super().setup()
        try:
            self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    def _forward(self, method: str) -> None:  # noqa: C901
        length = int(self.headers.get("Content-Length", 0) or 0)
        body = self.rfile.read(length) if length else b""

        # --- 本地观测端点（只绑 127.0.0.1，不转发上游、不计费） ---
        if method == "GET" and self.path.split("?")[0] == "/__pool":
            with _SESSION_LOCK:
                keys = {
                    k: {
                        "size": len(v),
                        "busy": sum(1 for e in v if e["lock"].locked()),
                        "channels": [e.get("ch", "?") for e in v],
                    }
                    for k, v in _SESSION_CACHE.items()
                }
                grow = {
                    "inflight": dict(_GROW_INFLIGHT),
                    "blocked_until": dict(_GROW_BLOCKED_UNTIL),
                    "watch": dict(_GROW_WATCH),
                    "failures": dict(_GROW_FAILURES),
                }
            with _STATS_LOCK:
                stats = dict(_STATS)
            payload = json.dumps(
                {
                    "pool_min": SESSION_POOL_MIN,
                    "pool_max": SESSION_POOL_MAX,
                    "pool_ceil": SESSION_POOL_CEIL,
                    "pool_src": _POOL_SRC,
                    "ttl_s": SESSION_TTL_S,
                    "grow_backoff_s": GROW_BACKOFF_S,
                    "grow_settle_s": GROW_SETTLE_S,
                    "keys": keys,
                    "grow": grow,
                    "stats": stats,
                },
                ensure_ascii=False,
            ).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            try:
                self.wfile.write(payload)
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
            return

        headers = {
            k: v
            for k, v in self.headers.items()
            if k.lower() not in ("host", "content-length", "connection")
        }

        # --- session 凭证注入（池化：多 channel 轮转 = 多倍并发） ---
        key = f"{method} {self.path.split('?')[0]}"
        has_auth = any(k.lower() == "authorization" for k in headers)
        injected = False
        held: dict | None = None
        grow = False
        if not has_auth:
            entry, queued, grow = _pool_pick(key, time.time())
            if entry is not None:
                held = entry
                headers["authorization"] = entry["auth"]
                injected = True
                with _STATS_LOCK:
                    _STATS["sess_hit"] += 1
                    if queued:
                        _STATS["sess_queue"] += 1
            else:
                with _STATS_LOCK:
                    _STATS["sess_miss"] += 1
                    if grow:
                        _STATS["sess_grow"] += 1
                if not grow:
                    # 池空且扩容被退避 / 名额占满 → 立刻 503。
                    # 让客户端退避重试，而不是每个请求都去撞一次链上 open。
                    payload = json.dumps(
                        {
                            "error": "session_pool_exhausted",
                            "message": "session 池暂无可用容量（扩容退避中或已达上限），请稍后重试",
                            "pool_min": SESSION_POOL_MIN,
                            "pool_max": SESSION_POOL_MAX,
                        }
                    ).encode()
                    self.send_response(503)
                    self.send_header("content-type", "application/json")
                    self.send_header("retry-after", str(int(GROW_BACKOFF_S)))
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)
                    _log(f"{method} {self.path[:70]} -> 503 pool_exhausted")
                    return

        try:
            # 单条 session 必须串行（否则网关回 session_capacity_reserved），
            # 但不同 channel 互不影响 —— 锁是**每条凭证一把**，不是每个 key 一把。
            code, hdr_pairs, data = _upstream_request(method, self.path, body, headers)
        except Exception as exc:  # noqa: BLE001
            data = json.dumps({"proxy_error": str(exc)[:300]}).encode()
            code, hdr_pairs = 502, []
        finally:
            if held is not None:
                try:
                    held["lock"].release()
                except RuntimeError:
                    pass

        # --- session 凭证捕获 / 失效 ---
        sent_auth = next((v for k, v in headers.items() if k.lower() == "authorization"), None)
        if code == 200 and sent_auth:
            if _pool_add(key, sent_auth, time.time()):
                with _STATS_LOCK:
                    _STATS["sess_capture"] += 1
                _log(f"[session] 捕获 {key} ch={_chan_of(sent_auth)}")
        elif code == 402 and injected and sent_auth:
            if _pool_drop(key, sent_auth):
                with _STATS_LOCK:
                    _STATS["sess_drop"] += 1
                _log(f"[session] 失效 {key} ch={_chan_of(sent_auth)}")

        if grow:
            # 扩容放行结束：无论上游回 200/402/502 都要归还计数
            _pool_grow_done(key)

        challenges = [v for (k, v) in hdr_pairs if k.lower() == "www-authenticate"]

        # 只在 402 时改写：把挑战列表裁成只剩目标币种
        if code == 402 and challenges:
            kept = []
            for line in challenges:
                match = _REQ_RE.search(line)
                if match and _decode_currency(match.group(1)) == ARGS.mint:
                    kept.append(line)
            if kept:
                _log(f"[402] {len(challenges)} challenge(s) -> kept {len(kept)} {ARGS.mint_label}")
                challenges = kept
            else:
                _log(
                    f"[402] WARN 目标币种 {ARGS.mint_label} 不在 {len(challenges)} 条挑战中，原样透传"
                )

        self.send_response(code)
        for key, value in hdr_pairs:
            low = key.lower()
            if low in (
                "transfer-encoding",
                "content-length",
                "connection",
                "www-authenticate",
                "keep-alive",
            ):
                continue
            self.send_header(key, value)
        for line in challenges:
            self.send_header("www-authenticate", line)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        _log(f"{method} {self.path[:70]} -> {code} ({len(data)}B)")

    def do_GET(self) -> None:  # noqa: N802
        self._forward("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._forward("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._forward("PUT")

    def do_DELETE(self) -> None:  # noqa: N802
        self._forward("DELETE")

    def log_message(self, *args) -> None:  # noqa: D401
        pass


class ThreadedServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 512


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="USDT-only MPP challenge 过滤代理 (keep-alive)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8897)
    parser.add_argument(
        "--upstream",
        default="https://generativelanguage.google.gateway-402.com",
        help="真实网关地址",
    )
    parser.add_argument(
        "--mint",
        default="usdt",
        help="目标币种 mint 地址，或别名 usdc/usdt/pyusd/cash",
    )
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--pool-max", type=int, default=64, help="上游连接池上限")
    parser.add_argument(
        "--config",
        default=None,
        help="与 paygem 共用的配置文件，读取 session_pool 块（min/max/退避）；"
        "缺省按 paygem 的规则自动定位",
    )
    parser.add_argument(
        "--session-pool-min",
        type=int,
        default=None,
        help="基线 session 数（覆盖配置）。低于此值在饱和时优先补满",
    )
    parser.add_argument(
        "--session-pool-max",
        type=int,
        default=None,
        help="session 数上限（覆盖配置）。每条锁 0.25 USDT 押金，可退",
    )
    return parser


def _default_config_path() -> str:
    """与 paygem 共用配置：显式 env 优先，其次按包内规则解析，最后给空串。

    硬编码 ``/opt/paygem/paygem.json`` 是开源化 bug：用户 clone 到别处、
    或 pip 安装时根本不存在这个路径，于是 session_pool 配置永远读不到。
    """
    env = os.environ.get("PAYGEM_CONFIG")
    if env:
        return env
    try:
        from .config import _resolve_config_path

        return str(_resolve_config_path())
    except Exception:  # noqa: BLE001
        return ""


def _load_pool_from_config(args: argparse.Namespace) -> None:
    """按 JSON → 环境变量 → CLI 优先级重载 ``session_pool`` 配置。

    既在启动时调用，也可由 ``SIGHUP`` 触发热重载 —— 不中断在飞连接、不丢内存池。
    """
    cfg = getattr(args, "config", None) or _default_config_path()
    if cfg:
        try:
            with open(cfg, "r", encoding="utf-8") as f:
                _apply_pool_cfg((json.load(f) or {}).get("session_pool"), f"{cfg}:session_pool")
        except FileNotFoundError:
            pass
        except Exception as exc:  # noqa: BLE001
            _log(f"[session] 读取 {cfg} 失败，沿用当前: {exc}")

    # 环境变量覆盖（与 paygem 一致：env > json），再被 CLI 覆盖。
    # 每层都走同一套校验：非法值整层忽略并报警，绝不"修正"成危险值。
    _apply_pool_size(
        os.environ.get("PAYGEM_SESSION_POOL_MIN"),
        os.environ.get("PAYGEM_SESSION_POOL_MAX"),
        "env",
    )
    _apply_pool_size(args.session_pool_min, args.session_pool_max, "cli")


def reload_pool() -> None:
    """SIGHUP 热重载入口：不断连接地刷新 session_pool 阈值（min/max/退避）。"""
    if "ARGS" not in globals() or ARGS is None:
        return
    with _SESSION_LOCK:
        _load_pool_from_config(ARGS)
    _log(
        f"[session] 重载池规模 min={SESSION_POOL_MIN} max={SESSION_POOL_MAX} "
        f"backoff={GROW_BACKOFF_S:.0f}s settle={GROW_SETTLE_S:.0f}s "
        f"ceil={SESSION_POOL_CEIL} (来源: {_POOL_SRC})"
    )


def configure(args: argparse.Namespace) -> None:
    """把 args 落到模块全局 —— Handler 与 _pool_* 都依赖这些全局量。"""
    global ARGS, _SSL_CTX, _POOL_MAX
    ARGS = args

    _load_pool_from_config(args)

    # 必须在池规模定下来之后再载入 —— 否则按默认值截断，
    # 盘上 4 条凭证只会被读进 1 条（实测踩过）。
    _session_load()
    _log(
        f"[session] 池规模 min={SESSION_POOL_MIN} max={SESSION_POOL_MAX} "
        f"backoff={GROW_BACKOFF_S:.0f}s settle={GROW_SETTLE_S:.0f}s "
        f"ceil={SESSION_POOL_CEIL} (来源: {_POOL_SRC})"
    )
    mint = args.mint.lower()
    if mint in MINT_ALIASES:
        args.mint_label = mint.upper()
        args.mint = MINT_ALIASES[mint]
    else:
        args.mint_label = args.mint[:8] + "…"

    args.upstream = args.upstream.rstrip("/")
    args._upstream_url = urllib.parse.urlsplit(args.upstream)

    _POOL_MAX = max(1, args.pool_max)
    _SSL_CTX = ssl.create_default_context()


def serve_in_thread(
    host: str = "127.0.0.1",
    port: int = 0,
    upstream: str = "https://generativelanguage.google.gateway-402.com",
    mint: str = "usdt",
    config: str | None = None,
    pool_max: int = 64,
) -> tuple[ThreadedServer, int]:
    """在后台线程起代理，返回 ``(server, 真实端口)``。

    ``port=0`` 让内核挑空闲端口 —— ``paygem serve`` 自动托管时用这个，
    避免和用户已有的 8897 撞车。调用方负责 ``server.shutdown()``。
    """
    args = build_arg_parser().parse_args([])
    args.host, args.port = host, port
    args.upstream, args.mint = upstream, mint
    args.config, args.pool_max = config, pool_max
    configure(args)

    server = ThreadedServer((args.host, args.port), Handler)
    real_port = int(server.server_address[1])
    threading.Thread(target=server.serve_forever, name="usdt-proxy", daemon=True).start()
    _log(
        f"embedded proxy listening {args.host}:{real_port} -> {args.upstream} "
        f"(keep {args.mint_label}, pool_max={_POOL_MAX})"
    )
    return server, real_port


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    configure(args)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, lambda _sig, _frm: reload_pool())
    _log(
        f"USDT-only challenge proxy (keep-alive)  {args.host}:{args.port} -> {args.upstream}  "
        f"(keep {args.mint_label} = {args.mint}, pool_max={_POOL_MAX}, "
        f"session_pool_max={SESSION_POOL_MAX})"
    )
    with ThreadedServer((args.host, args.port), Handler) as server:
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            _log("bye")
    return 0


if __name__ == "__main__":
    sys.exit(main())
