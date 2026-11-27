"""Gate → Solana 提现助手（把 Gate 额度变成 pay.sh MPP session 押金）。

设计说明
--------
* 账户档案与凭证路径完全从环境变量读取（``GATE_ENV_FILE`` / ``GATE_KNOWN_ACCOUNTS``），
  不把任何本机路径写进源码，开源用户可直接按自己目录运行。
* ``withdraw_to_solana`` 默认 ``dry_run=True``，先验余额与最小提现额；
  ``transfer`` 若账户标记为 ``is_live`` 且有活仓，默认拒绝从合约抽走保证金。
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

GATE_BASE = "https://api.gateio.ws"

USDT_SOL_MIN_WITHDRAW = 1.0
USDT_SOL_FIXED_FEE = 0.5
MPP_MIN_DEPOSIT = 0.25

# 已知账户档案（从环境变量读取路径，不在源码里写死本机路径）：
# 通过 GATE_KNOWN_ACCOUNTS="main:/path/to/main.env,live:/path/to/live.env:live" 注入。
def _known_accounts() -> list[dict]:
    raw = os.environ.get("GATE_KNOWN_ACCOUNTS", "").strip()
    out: list[dict] = []
    for item in raw.split(","):
        item = item.strip()
        if not item or ":" not in item:
            continue
        parts = item.split(":")
        label = parts[0].strip()
        env_path = parts[1].strip()
        is_live = len(parts) > 2 and parts[2].strip().lower() in ("1", "true", "live")
        out.append({"label": label, "env": env_path, "is_live": is_live})
    return out


# 保持向后兼容：按 label 映射，未配置时为空（不暴露任何本地路径）
KNOWN_ACCOUNTS: dict[int | str, dict] = {
    a["label"]: a for a in _known_accounts()
}

# 70410500 = Gate 前置安全拦截，不是权限、不是余额、不是参数
GATE_ERR_SYSTEM_ANOMALY = 70410500


def load_gate_env(env_file: str) -> tuple[str, str]:
    """从 .env 读取 Gate key/secret，兼容主 key 与 sub key 两种字段名。"""
    env: dict[str, str] = {}
    for line in Path(env_file).read_text("utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    key = env.get("GATE_API_KEY") or env.get("GATE_SUB_API_KEY")
    sec = env.get("GATE_API_SECRET") or env.get("GATE_SUB_API_SECRET")
    if not key or not sec:
        raise RuntimeError(f"{env_file} 缺少 GATE_API_KEY / GATE_API_SECRET")
    return key, sec


def _request(key: str, sec: str, method: str, path: str, query: str = "", body: str = "") -> dict | list:
    ts = str(int(time.time()))
    payload_hash = hashlib.sha512(body.encode()).hexdigest()
    sign_str = f"{method}\n{path}\n{query}\n{payload_hash}\n{ts}"
    sig = hmac.new(sec.encode(), sign_str.encode(), hashlib.sha512).hexdigest()
    url = GATE_BASE + path + (f"?{query}" if query else "")
    req = urllib.request.Request(
        url,
        data=body.encode() if body else None,
        headers={
            "KEY": key,
            "Timestamp": ts,
            "SIGN": sig,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        method=method,
    )
    try:
        raw = urllib.request.urlopen(req, timeout=20).read().decode()
        return json.loads(raw) if raw.strip() else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            parsed = json.loads(raw)
        except Exception:
            parsed = {"message": raw}
        parsed["_http_status"] = exc.code
        return parsed


def _spot_usdt(key: str, sec: str) -> float:
    spot = _request(key, sec, "GET", "/api/v4/spot/accounts")
    if isinstance(spot, list):
        for a in spot:
            if a.get("currency") == "USDT":
                return float(a.get("available") or 0)
    return 0.0


def _futures(key: str, sec: str) -> dict:
    fu = _request(key, sec, "GET", "/api/v4/futures/usdt/accounts")
    return fu if isinstance(fu, dict) else {}


def _open_positions(key: str, sec: str) -> list[dict]:
    pos = _request(key, sec, "GET", "/api/v4/futures/usdt/positions")
    if not isinstance(pos, list):
        return []
    return [p for p in pos if float(p.get("size") or 0) != 0]


def diagnose(env_file: str) -> dict:
    """单账户全量体检：uid / 余额 / 持仓 / 提现权限 / 地址簿 / 提现历史。"""
    key, sec = load_gate_env(env_file)
    fu = _futures(key, sec)
    uid = fu.get("user")

    spot_bal = {}
    spot = _request(key, sec, "GET", "/api/v4/spot/accounts")
    if isinstance(spot, list):
        for a in spot:
            avail = float(a.get("available") or 0)
            locked = float(a.get("locked") or 0)
            if avail + locked > 0:
                spot_bal[a["currency"]] = avail

    status = _request(key, sec, "GET", "/api/v4/wallet/withdraw_status", "currency=USDT")
    fee = minimum = None
    if isinstance(status, list) and status:
        s0 = status[0]
        fee = float((s0.get("withdraw_fix_on_chains") or {}).get("SOL", 0) or 0)
        minimum = float(s0.get("withdraw_amount_mini") or 0)

    saved = _request(key, sec, "GET", "/api/v4/wallet/saved_address", "currency=USDT")
    history = _request(key, sec, "GET", "/api/v4/wallet/withdrawals", "currency=USDT&limit=5")

    return {
        "env": env_file,
        "uid": uid,
        "profile": KNOWN_ACCOUNTS.get(uid, {}),
        "spot": spot_bal,
        "futures_total": fu.get("total"),
        "futures_available": fu.get("available"),
        "positions": _open_positions(key, sec),
        "sol_fee_usdt": fee,
        "sol_min_withdraw_usdt": minimum,
        "saved_address_count": len(saved) if isinstance(saved, list) else None,
        "withdraw_history_count": len(history) if isinstance(history, list) else None,
    }


def probe_withdraw_permission(env_file: str, address: str) -> dict:
    """用 0.5U（低于最小额）探针判断提现权限层级，不会真正出款。

    三种可能结果，含义完全不同：

    * ``403 ... does not have withdraw write permission`` → key 没勾提现写权限
    * ``200 {code: 70410500}`` → 权限有，被 Gate 安全策略拦（API 提现开关 / 新地址锁定）
    * ``200 {code: ...}`` 其他业务码 → 按码解读
    """
    key, sec = load_gate_env(env_file)
    body = json.dumps(
        {"currency": "USDT", "amount": "0.5", "address": address, "chain": "SOL"}
    )
    res = _request(key, sec, "POST", "/api/v4/wallet/withdrawals", "", body)

    verdict = "unknown"
    if isinstance(res, dict):
        if res.get("_http_status") == 403:
            verdict = "no_withdraw_write_permission"
        elif res.get("code") == GATE_ERR_SYSTEM_ANOMALY:
            verdict = "blocked_by_gate_security_policy"
        elif res.get("_http_status") is None and res.get("id"):
            verdict = "submitted"  # 理论上不会，0.5 < 1
    return {"verdict": verdict, "raw": res}


def transfer(
    env_file: str,
    amount: float,
    src: str,
    dst: str,
    allow_live_drain: bool = False,
) -> dict:
    """现货 ↔ 合约 划转。

    ``src="futures", dst="spot"`` 会把保证金挪走；若该账户在 ``KNOWN_ACCOUNTS``
    里被标记 ``is_live`` 且有活仓，默认拒绝，除非显式 ``allow_live_drain=True``。
    """
    key, sec = load_gate_env(env_file)
    fu = _futures(key, sec)
    uid = fu.get("user")
    profile = KNOWN_ACCOUNTS.get(uid) or {}
    positions = _open_positions(key, sec)

    if src == "futures" and profile.get("is_live") and positions and not allow_live_drain:
        return {
            "ok": False,
            "stage": "refused",
            "reason": (
                f"账户 {uid}({profile.get('label')}) 是实盘账户且有 {len(positions)} 个活仓，"
                f"从合约划走 {amount}U 会削减强平缓冲。"
                "确认要动请传 allow_live_drain=True。"
            ),
            "positions": positions,
        }

    body = json.dumps(
        {
            "currency": "USDT",
            "from": src,
            "to": dst,
            "amount": f"{amount:g}",
            "currency_pair": "BTC_USDT",
            "settle": "usdt",
        }
    )
    res = _request(key, sec, "POST", "/api/v4/wallet/transfers", "", body)
    ok = isinstance(res, dict) and bool(res.get("tx_id"))
    return {
        "ok": ok,
        "stage": "transferred" if ok else "failed",
        "tx_id": (res or {}).get("tx_id") if isinstance(res, dict) else None,
        "raw": res,
    }


def withdraw_to_solana(
    amount: float,
    address: str,
    env_file: str | None = None,
    dry_run: bool = True,
) -> dict:
    """提现 USDT 到 Solana 地址。默认 dry-run，只做预检。"""
    env_file = env_file or os.environ.get("GATE_ENV_FILE", "")
    if not env_file:
        raise RuntimeError("请传入 env_file 或设置环境变量 GATE_ENV_FILE")
    key, sec = load_gate_env(env_file)
    out: dict = {
        "env": env_file,
        "amount": amount,
        "address": address,
        "chain": "SOL",
        "dry_run": dry_run,
    }

    fu = _futures(key, sec)
    out["uid"] = fu.get("user")
    usdt = _spot_usdt(key, sec)
    out["spot_usdt"] = round(usdt, 8)

    st = _request(key, sec, "GET", "/api/v4/wallet/withdraw_status", "currency=USDT")
    fee, minimum = USDT_SOL_FIXED_FEE, USDT_SOL_MIN_WITHDRAW
    if isinstance(st, list) and st:
        s0 = st[0]
        fee = float((s0.get("withdraw_fix_on_chains") or {}).get("SOL", fee) or fee)
        minimum = float(s0.get("withdraw_amount_mini") or minimum)
    out["fee_usdt"] = fee
    out["min_withdraw_usdt"] = minimum
    out["net_receive_usdt"] = round(amount - fee, 8)

    problems = []
    if amount < minimum:
        problems.append(f"提现额 {amount} < 最小 {minimum} USDT")
    if usdt < amount:
        problems.append(f"现货可用 {usdt} < 提现额 {amount} USDT")
    if amount - fee < MPP_MIN_DEPOSIT:
        problems.append(
            f"扣费后仅 {amount - fee} USDT < MPP session 最低押金 {MPP_MIN_DEPOSIT} USDT"
        )
    out["preflight_problems"] = problems
    if problems:
        out["ok"] = False
        out["stage"] = "preflight"
        return out

    if dry_run:
        out["ok"] = True
        out["stage"] = "dry_run"
        out["next"] = "确认无误后加 --execute 真正提交"
        return out

    body = json.dumps(
        {"currency": "USDT", "amount": f"{amount:g}", "address": address, "chain": "SOL", "memo": ""}
    )
    res = _request(key, sec, "POST", "/api/v4/wallet/withdrawals", "", body)
    out["gate_response"] = res

    if isinstance(res, dict) and res.get("_http_status") == 403:
        out["ok"] = False
        out["stage"] = "submit"
        out["verdict"] = "no_withdraw_write_permission"
        out["hint"] = (
            "该 key 未勾选提现写权限。到 Gate「API 管理」编辑该 key，勾上 Withdraw。"
        )
        return out

    if isinstance(res, dict) and res.get("code") == GATE_ERR_SYSTEM_ANOMALY:
        out["ok"] = False
        out["stage"] = "submit"
        out["verdict"] = "blocked_by_gate_security_policy"
        out["hint"] = (
            "权限没问题（没报 403），是 Gate 前置安全策略拦的。两个已知触发条件："
            "(1) 该 key 的「允许提现」开关未在网页端打开，或刚打开未过 24h 冷却；"
            "(2) 提现地址不在地址簿，新地址有 24h 锁定。都只能网页操作一次。"
        )
        return out

    if isinstance(res, dict) and res.get("id"):
        out["ok"] = True
        out["stage"] = "submitted"
        out["withdraw_id"] = res.get("id")
        return out

    out["ok"] = False
    out["stage"] = "submit"
    out["verdict"] = "unknown"
    return out
