"""paygem 体检：把「为什么跑不起来」翻译成人话。

设计原则
--------
1. **只读** —— 不花钱、不开 session、不改配置、不动链上。
2. **每项失败都给可复制粘贴的修复命令**，不给「请检查配置」这种废话。
3. **无法判定就标 ``None``**，绝不用「看起来 ok」骗人。用户第一次跑
   paygem 时最怕的就是「启动成功但第一次请求才炸」，所以能提前查的全查。
4. 检查顺序 = 用户实际卡住的顺序：二进制 → 账户 → 钱 → 端口 → 网关。

为什么单独一个模块而不是塞进 cli.py
------------------------------------
``doctor`` 既被 CLI 调用，也被 ``serve`` 启动预检调用，还要被测试直接
import。塞在 cli.py 里会形成 cli → server → cli 的循环依赖。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import DEFAULT_PAY_BIN, SESSION_POOL_CEIL, Settings

# 每条 MPP session 的押金（USDT，可退）。与 paygem/usdt_proxy.py 保持一致。
MIN_DEPOSIT_USDT = 0.25

# 官方 pay 二进制发布地址（与 scripts/install.sh 保持一致）。
PAY_VERSION = "0.30.0"
PAY_RELEASE_URL = (
    "https://github.com/solana-foundation/pay/releases/download/"
    f"pay-v{PAY_VERSION}/pay-x86_64-unknown-linux-gnu.tar.gz"
)

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_OSC8_RE = re.compile(r"\x1b\]8;;[^\x1b]*\x1b\\")


@dataclass
class Check:
    """一项体检结果。

    ``ok`` 三态：``True`` 通过 / ``False`` 失败 / ``None`` 无法判定（跳过）。
    ``fix`` 是**可直接复制粘贴**的修复命令，不是建议。
    """

    id: str
    title: str
    ok: bool | None
    detail: str
    fix: str | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "id": self.id,
            "title": self.title,
            "ok": self.ok,
            "detail": self.detail,
        }
        if self.fix:
            d["fix"] = self.fix
        if self.data:
            d["data"] = self.data
        return d


# ---------------------------------------------------------------------------
# 单项检查
# ---------------------------------------------------------------------------
def check_pay_bin(settings: Settings) -> Check:
    """pay 二进制：存在 + 可执行 + 能跑 ``--version``。"""
    path = settings.pay_bin
    p = Path(path)

    # 配置写的是命令名（例如 "pay"，pip 安装后默认如此）：直接走 PATH 查找
    if os.sep not in path and "/" not in path and not p.exists():
        found = shutil.which(path)
        if found:
            path = found
            p = Path(path)

    if not p.exists():
        found = shutil.which("pay")
        if found:
            return Check(
                "pay_bin",
                "pay 命令行",
                True,
                f"PATH 里找到 {found}（配置写的是 {path}）",
                fix=f'把 paygem.json 的 "pay_bin" 改成 "{found}"，或 export PAYGEM_PAY_BIN={found}',
            )
        return Check(
            "pay_bin",
            "pay 命令行",
            False,
            f"找不到 {path}，PATH 里也没有 pay",
            fix=f"bash scripts/install.sh    # 或手动: curl -sSL {PAY_RELEASE_URL} | tar xz -C bin/",
        )

    if not os.access(path, os.X_OK):
        return Check(
            "pay_bin",
            "pay 命令行",
            False,
            f"{path} 存在但没有可执行权限",
            fix=f"chmod +x {path}",
        )

    try:
        out = subprocess.run(
            [path, "--version"], capture_output=True, text=True, timeout=20
        )
    except Exception as exc:  # noqa: BLE001
        return Check(
            "pay_bin",
            "pay 命令行",
            False,
            f"{path} 跑不起来：{type(exc).__name__}: {exc}",
            fix=f"{path} --version    # 手动复现看完整报错",
        )

    raw = _ANSI_RE.sub("", (out.stdout or "") + (out.stderr or "")).strip()
    first = raw.splitlines()[0] if raw else "?"
    if out.returncode != 0:
        return Check(
            "pay_bin",
            "pay 命令行",
            False,
            f"{path} --version 退出码 {out.returncode}：{first[:200]}",
            fix=f"{path} --version    # 手动复现",
        )
    return Check("pay_bin", "pay 命令行", True, f"{path} → {first[:120]}")


def _account_list_raw(settings: Settings) -> str:
    """跑一次 ``pay account list``，返回清洗后的文本。

    **实测单次约 3.2s**（要查链上余额），所以 :func:`diagnose` 只调一次，
    结果传给账户/预算两项检查 —— 否则 serve 启动预检光这一项就吃掉 6 秒。

    注意：pay 的表格走 **stderr**，必须两路都收。
    """
    try:
        out = subprocess.run(
            [settings.pay_bin, "account", "list"],
            capture_output=True,
            text=True,
            timeout=60,
            env={**os.environ, "NO_COLOR": "1", "PAY_NO_TUI": "1"},
        )
    except Exception as exc:  # noqa: BLE001
        return f"__ERROR__ {type(exc).__name__}: {exc}"
    return _OSC8_RE.sub("", _ANSI_RE.sub("", (out.stdout or "") + (out.stderr or "")))


def check_account(settings: Settings, raw: str | None = None) -> Check:
    """Solana 账户：``pay account list`` 里有没有 mainnet 默认账户（= 有没有私钥）。"""
    if raw is None:
        raw = _account_list_raw(settings)

    if raw.startswith("__ERROR__"):
        return Check(
            "account",
            "Solana 账户",
            None,
            f"无法执行 pay account list：{raw[len('__ERROR__ '):]}",
        )

    mainnet = [
        ln.strip()
        for ln in raw.splitlines()
        if "mainnet" in ln and ("●" in ln or "*" in ln)
    ]
    if not mainnet:
        return Check(
            "account",
            "Solana 账户",
            False,
            "没有 mainnet 默认账户（pay 找不到可用私钥）",
            fix="pay setup    # 官方引导：生成 keypair → 加密存储 → 引导充值",
            data={"raw_head": raw.strip().splitlines()[:6]},
        )
    return Check("account", "Solana 账户", True, mainnet[0][:160])


def _parse_usdt(raw: str) -> float | None:
    """从 ``pay account list`` 输出里抠 USDT 余额（形如 ``- USDT   1.02``）。"""
    m = re.search(r"USDT\s+([0-9]+(?:\.[0-9]+)?)", raw)
    return float(m.group(1)) if m else None


def check_budget(settings: Settings, raw: str | None = None) -> Check:
    """押金预算：``session_pool.max × 0.25 USDT`` 是否够。"""
    need = round(settings.session_pool.max * MIN_DEPOSIT_USDT, 4)
    lo, hi = settings.session_pool.min, settings.session_pool.max

    if raw is None:
        raw = _account_list_raw(settings)
    free = None if raw.startswith("__ERROR__") else _parse_usdt(raw)

    if free is None:
        return Check(
            "budget",
            "押金预算",
            None,
            f"池上限 {hi} 条需 {need:.2f} USDT 押金；USDT 余额读不到（pay 缓存未命中）",
            fix="python3 -m paygem.cli doctor --probe    # 走 RPC 精确查余额",
            data={"need_usdt": need, "pool_min": lo, "pool_max": hi},
        )

    affordable = int(free // MIN_DEPOSIT_USDT)
    if affordable >= hi:
        return Check(
            "budget",
            "押金预算",
            True,
            f"自由 {free:.2f} USDT，够开 {hi} 条（需 {need:.2f}）",
            data={"free_usdt": free, "need_usdt": need, "affordable": affordable},
        )
    if affordable >= lo:
        return Check(
            "budget",
            "押金预算",
            True,
            f"自由 {free:.2f} USDT 只够 {affordable} 条（配置 {lo}~{hi}）；"
            f"实际会停在 {affordable} 条，不会报错",
            fix=f'想用满 {hi} 条：pay topup，或把 session_pool.max 改成 {affordable}',
            data={"free_usdt": free, "need_usdt": need, "affordable": affordable},
        )
    return Check(
        "budget",
        "押金预算",
        False,
        f"自由 {free:.2f} USDT 连 1 条都开不了（每条押 {MIN_DEPOSIT_USDT} USDT）",
        fix="pay topup    # 或从交易所转 USDT(Solana) 到 pay account list 里的地址",
        data={"free_usdt": free, "need_usdt": need, "affordable": affordable},
    )


def check_port(settings: Settings) -> Check:
    """监听端口是否空闲。"""
    host, port = settings.host, int(settings.port)
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.settimeout(0.5)
        s.bind((host, port))
        return Check("port", "监听端口", True, f"{host}:{port} 空闲")
    except OSError as exc:
        return Check(
            "port",
            "监听端口",
            False,
            f"{host}:{port} 被占用（{exc.strerror or exc}）",
            fix=f"python3 -m paygem.cli serve --port {port + 1}    # 或先停掉占用进程",
        )
    finally:
        s.close()


def check_gateway(settings: Settings) -> Check:
    """网关 TCP 连通性（只建连不断言协议，不产生费用）。"""
    url = settings.gateway
    parsed = urllib.parse.urlparse(url)
    host = parsed.hostname
    if not host:
        return Check("gateway", "上游网关", None, f"gateway 不是合法 URL：{url}")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    local = host in ("127.0.0.1", "localhost", "::1")
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.settimeout(3.0)
        s.connect((host, port))
        detail = f"{host}:{port} 可连通"
        if not local:
            detail += "；serve 会自动托管 USDT 过滤代理（pay CLI 只认 USDC 的坑自动绕过）"
        return Check("gateway", "上游网关", True, detail)
    except OSError as exc:
        return Check(
            "gateway",
            "上游网关",
            False,
            f"{host}:{port} 连不上（{exc.strerror or exc}）",
            fix=(
                "python3 -m paygem.cli serve 会自动起内置代理；"
                "或手动 python3 -m paygem.usdt_proxy --port 8897"
                if local
                else "检查网络 / 代理设置；国内直连官方网关可能被墙"
            ),
        )
    finally:
        s.close()


def check_config_file(path: str | os.PathLike | None) -> Check:
    """配置文件是否存在且可解析。"""
    if not path:
        return Check("config", "配置文件", None, "使用内置默认值（未指定配置文件）")
    p = Path(path)
    if not p.exists():
        return Check(
            "config",
            "配置文件",
            None,
            f"{p} 不存在，将使用内置默认值（首次 serve 会自动生成一份）",
        )
    try:
        json.loads(p.read_text("utf-8"))
    except Exception as exc:  # noqa: BLE001
        return Check(
            "config",
            "配置文件",
            False,
            f"{p} 解析失败：{exc}",
            fix=f"mv {p} {p}.bak && python3 -m paygem.cli serve    # 重新生成",
        )
    return Check("config", "配置文件", True, f"{p} 可解析")


# ---------------------------------------------------------------------------
# 编排 + 渲染
# ---------------------------------------------------------------------------
def diagnose(
    settings: Settings,
    config_path: str | os.PathLike | None = None,
    *,
    probe: bool = False,
    fast: bool = False,
) -> list[Check]:
    """跑全部检查。

    ``probe=True`` 额外做付费/联网探测（当前仅影响定价项）。
    ``fast=True`` 跳过 ``pay account list``（实测 3.2s）—— serve 启动预检用，
    不该让起个服务先等 3 秒。账户/预算留给 ``paygem doctor`` 查。
    """
    checks: list[Check] = [check_pay_bin(settings)]

    if fast:
        checks.append(
            Check("account", "Solana 账户", None, "启动预检跳过（paygem doctor 可查）")
        )
        checks.append(
            Check("budget", "押金预算", None, "启动预检跳过（paygem doctor 可查）")
        )
    else:
        # 只跑一次 pay account list：它要查链上余额，实测 3.2s，
        # 账户和预算两项共用这份输出。
        raw = _account_list_raw(settings)
        checks.append(check_account(settings, raw))
        checks.append(check_budget(settings, raw))

    checks += [
        check_port(settings),
        check_gateway(settings),
        check_config_file(config_path),
    ]
    if probe:
        checks.append(_check_pricing_probe(settings))
    return checks


def _check_pricing_probe(settings: Settings) -> Check:
    """直连网关探一次 402 定价（不花钱，但会走网络）。"""
    from .config import EMBED_MODELS

    try:
        from .transport import PayTransport

        t = PayTransport(pay_bin=settings.pay_bin, gateway=settings.gateway, direct=True)
        res = t.post(
            f"/v1beta/models/{settings.model}:embedContent",
            {"content": {"parts": [{"text": "probe"}]}},
            account="probe",
        )
        payload = res.payload
        if isinstance(payload, dict) and payload.get("error") == "payment_required":
            dims = (payload.get("pricing") or {}).get("dimensions") or []
            prices = [d.get("price_usd") for d in dims]
            return Check(
                "pricing",
                "网关定价",
                True,
                f"{settings.model}:embedContent → 402，单价 {prices} USD/1M tokens",
                data={"prices": prices},
            )
        return Check("pricing", "网关定价", True, f"未触发 402（{str(payload)[:120]}）")
    except Exception as exc:  # noqa: BLE001
        return Check(
            "pricing",
            "网关定价",
            None,
            f"探测失败：{type(exc).__name__}: {str(exc)[:160]}",
        )


_ICON = {True: "✓", False: "✗", None: "?"}


def render_human(checks: list[Check]) -> str:
    """人话渲染：一行一项，失败项紧跟一行 → 修复命令。"""
    lines: list[str] = []
    for c in checks:
        lines.append(f"  [{_ICON[c.ok]}] {c.title}：{c.detail}")
        if c.ok is False and c.fix:
            lines.append(f"      → {c.fix}")
    return "\n".join(lines)


def summarize(checks: list[Check]) -> str:
    fails = [c for c in checks if c.ok is False]
    unknown = [c for c in checks if c.ok is None]
    if not fails:
        tail = f"（{len(unknown)} 项无法判定，不影响启动）" if unknown else ""
        return f"全部通过{tail}。起服务：python3 -m paygem.cli serve"
    return f"有 {len(fails)} 项需要处理：{'、'.join(c.title for c in fails)}"


def render_json(checks: list[Check]) -> dict[str, Any]:
    return {
        "ok": all(c.ok is not False for c in checks),
        "summary": summarize(checks),
        "checks": [c.as_dict() for c in checks],
    }


# ---------------------------------------------------------------------------
# 池状态人话 verdict（消费 402 代理的 /__pool 原始结构）
# ---------------------------------------------------------------------------
def pool_verdict(proxy: dict) -> str:
    """把代理 ``/__pool`` 的原始状态翻译成一句人话。

    代理返回的是运维视角的数字（``keys`` / ``grow`` / ``stats``），用户看
    不懂「blocked_until 有个未来时间戳」是什么意思。这里只回答一个问题：
    **现在池子怎么样，我该不该动手**。
    """
    lo = int(proxy.get("pool_min") or 0)
    hi = int(proxy.get("pool_max") or 0)
    keys = proxy.get("keys") or {}
    total = sum(int(v.get("size") or 0) for v in keys.values() if isinstance(v, dict))
    busy = sum(int(v.get("busy") or 0) for v in keys.values() if isinstance(v, dict))

    grow = proxy.get("grow") or {}
    failures = grow.get("failures") or {}
    blocked = grow.get("blocked_until") or {}
    now = time.time()

    # 1) 扩容失败 —— 这是最需要用户动手的状态（通常是押金不足）
    if failures:
        key, val = next(iter(failures.items()))
        reason = val[1] if isinstance(val, (list, tuple)) and len(val) > 1 else "未知"
        until = blocked.get(key)
        if isinstance(until, (int, float)) and until > now:
            return f"扩容失败：{reason}；{int(until - now)}s 后自动重试"
        return f"扩容失败：{reason}；下次饱和时会重试"

    # 2) 退避中
    for _key, until in blocked.items():
        if isinstance(until, (int, float)) and until > now:
            return f"扩容退避中，{int(until - now)}s 后自动重试"

    # 3) 池空
    if total == 0:
        return "池空：还没有 session，第一次请求会自动开一条（约 1.9s）"

    # 4) 饱和且在扩容
    if busy >= total and total < hi:
        return f"饱和：{total} 条全忙，正在扩容（上限 {hi}）"

    # 5) 低于基线
    if total < lo:
        return f"偏少：{total} 条（基线 {lo}），饱和时会补到 {lo}"

    return f"健康：{total} 条（{busy} 忙 / {total - busy} 闲），上限 {hi}"
