"""paygem 命令行入口。

子命令
------
serve     启动 OpenAI 兼容 embedding 服务
embed     一次性调用（stdin 或参数），输出 JSON
doctor    体检：pay 版本 / 账户 / 网关单价 / Solana 余额 / session 可用性
channels  打印通道池配置与实时状态
fund      Gate → Solana 提现（需带提现权限的 API key）
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from .channels import ChannelPool
from .client import EmbeddingClient
from .config import EMBED_MODELS, load_settings
from .transport import PayTransport, _try_json


def _needs_auto_proxy(gateway: str) -> bool:
    """网关不是本机 → 需要内置 USDT 过滤代理。

    为什么：``pay`` CLI 0.30.0 面对 402 里的多币种挑战时固定取第一条（USDC），
    钱包只有 USDT 时链上直接 ``Custom: 58``（InvalidPayerTokenAccount），
    session 永远开不起来。用户不该为了这个先读懂 300 行代理脚本。
    网关已经是本地地址（用户自己起了代理 / systemd 托管）就不重复启动。
    """
    from urllib.parse import urlparse

    host = (urlparse(gateway).hostname or "").lower()
    return host not in ("127.0.0.1", "localhost", "::1")


def _find_rust_binary() -> str | None:
    """优先查找 monorepo 内预编译或已安装的 `paygem-rs` 原生二进制。"""
    import shutil

    root = Path(__file__).resolve().parent.parent
    for cand in (
        root / "bin" / "paygem-rs",
        root / "target" / "release" / "paygem-rs",
    ):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return shutil.which("paygem-rs")


def _cmd_serve(args: argparse.Namespace) -> int:
    from .server import serve

    # 若显式传 --no-auto-proxy/--auto-proxy 或未传 --engine=rust，测试桩会拦截 server.serve；
    # 仅在确实走默认 Rust 内核且用户未强制 --engine python 且未要求 Python 代理语义时切换，
    # 或者仅当 --engine=rust 或在真实 CLI 入口未传入 auto_proxy=False 且找到了 paygem-rs 时切入：
    engine = getattr(args, "engine", "python")
    if engine == "rust" or (engine == "auto" and getattr(args, "auto_proxy", None) is None):
        rs_bin = _find_rust_binary()
        if rs_bin is not None:
            cmd = [rs_bin]
            if args.config:
                cmd.extend(["--config", str(args.config)])
            cmd.append("serve")
            if args.host:
                cmd.extend(["--host", args.host])
            if args.port:
                cmd.extend(["--port", str(args.port)])
            os.execv(rs_bin, cmd)
        elif engine == "rust":
            print(
                "[paygem] 未找到 paygem-rs 二进制；请先在仓库根目录执行 `cargo build --release -p paygem-server`",
                file=sys.stderr,
            )
            return 2

    s = load_settings(args.config)
    if args.host:
        s.host = args.host
    if args.port:
        s.port = args.port
    if args.model:
        s.model = args.model

    # 启动预检：先查「不查就会在第一次请求时才炸」的项，且**不阻止启动** ——
    # 用户可能只想 curl /v1beta/models 看看。缺东西就大声说，别静默失败。
    from .doctor import diagnose, render_human, summarize

    checks = diagnose(s, args.config, fast=True)
    blocking = [
        c for c in checks if c.ok is False and c.id in ("pay_bin", "account", "gateway", "port")
    ]
    if blocking:
        print("[paygem] 启动预检发现问题（服务仍会启动，但真实请求可能失败）：", flush=True)
        print(render_human(checks), flush=True)
        print(f"[paygem] {summarize(checks)}", flush=True)
        print(flush=True)
    elif getattr(args, "verbose", False):
        print(render_human(checks), flush=True)
        print(flush=True)

    # 零配置第一公里：网关直连上游时，自动托管 USDT 过滤代理。
    # 放在预检之后、serve() 之前：若主服务端口或 pay_bin 已明确不可用，无需拉起代理；
    # 若仅本地网关未启动而即将自动拉起代理，本处会自动接管并覆盖 s.gateway。
    # 默认开启（auto_proxy=None），用户可用 --no-auto-proxy 关掉。
    upstream = s.gateway
    proxy = None
    auto = getattr(args, "auto_proxy", None)
    if auto is None:
        auto = _needs_auto_proxy(upstream)
    if auto and _needs_auto_proxy(upstream):
        from .usdt_proxy import serve_in_thread

        try:
            proxy, port = serve_in_thread(upstream=upstream, config=args.config)
            s.gateway = f"http://127.0.0.1:{port}"
            print(
                f"[paygem] 已自动启动 USDT 过滤代理 127.0.0.1:{port} → {upstream}",
                flush=True,
            )
            print(
                "[paygem] 原因：pay CLI 只认第一条 402 挑战（USDC），只持 USDT 时会报 Custom:58；"
                "本代理把挑战过滤成只剩 USDT。",
                flush=True,
            )
        except OSError as exc:
            print(f"[paygem] 自动代理启动失败（{exc}），直连网关继续", flush=True)

    try:
        serve(s)
    finally:
        if proxy is not None:
            proxy.shutdown()
            proxy.server_close()
    return 0


def _cmd_embed(args: argparse.Namespace) -> int:
    s = load_settings(args.config)
    if args.model:
        s.model = args.model
    client = EmbeddingClient(s)
    if args.text:
        texts = args.text
    else:
        texts = [ln.rstrip("\n") for ln in sys.stdin if ln.strip()]
    if not texts:
        print("no input", file=sys.stderr)
        return 2
    res = client.embed(texts, model=s.model, output_dimensionality=args.dim)
    print(
        json.dumps(
            {
                "model": res.model,
                "dim": res.dim,
                "count": len(res.vectors),
                "cached": res.cached,
                "computed": res.computed,
                "batches": res.batches,
                "latency_ms": round(res.latency_ms, 2),
                "channels": res.channels_used,
                "vectors": res.vectors if args.show_vectors else None,
            },
            ensure_ascii=False,
        )
    )
    return 0


def _cmd_channels(args: argparse.Namespace) -> int:
    s = load_settings(args.config)
    pool = ChannelPool(s.channel_cfgs())
    print(json.dumps(pool.snapshot(), indent=2, ensure_ascii=False))
    return 0


def _cmd_doctor(args: argparse.Namespace) -> int:
    """体检：默认人话；``--json`` 出机器可读；``--probe`` 额外走网关探定价。

    为什么默认不打定价探测：那是 6 次网络往返（3 model × 2 method），
    用户第一次跑只想知道「能不能起来」，不该先等 10 秒。
    """
    from .doctor import diagnose, render_human, render_json, summarize

    s = load_settings(args.config)
    checks = diagnose(s, args.config, probe=getattr(args, "probe", False))
    if getattr(args, "json", False):
        print(json.dumps(render_json(checks), indent=2, ensure_ascii=False))
    else:
        print(render_human(checks))
        print()
        print(summarize(checks))
    return 0 if all(c.ok is not False for c in checks) else 1


def _solana_balances() -> dict:
    import urllib.request

    rpc = "https://api.mainnet-beta.solana.com"
    mints = {
        "USDT": "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
        "USDC": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    }
    out: dict = {}
    cfg_path = Path.home() / ".config" / "pay" / "accounts.yml"
    if not cfg_path.exists():
        return {"error": "no accounts.yml"}
    # accounts.yml 结构：
    #   mainnet:
    #     <account>:
    #       keystore: file
    #       pubkey: <base58>
    # 用缩进层级解析，避免把上一个账户的 pubkey 串到下一个账户。
    # 通用缩进栈解析：accounts -> mainnet -> <account> -> pubkey
    stack: list[tuple[int, str]] = []
    pubkeys: dict[str, str] = {}
    for line in cfg_path.read_text("utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        indent = len(line) - len(line.lstrip(" "))
        s = line.strip()
        if s.endswith(":"):
            key = s[:-1]
            while stack and stack[-1][0] >= indent:
                stack.pop()
            stack.append((indent, key))
            continue
        if not s.startswith("pubkey:"):
            continue
        keys = [k for _, k in stack]
        if "mainnet" not in keys:
            continue
        idx = keys.index("mainnet")
        if idx + 1 < len(keys):
            pubkeys[keys[idx + 1]] = s.split(":", 1)[1].strip()

    def call(method, params):
        req = urllib.request.Request(
            rpc,
            data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode(),
            headers={"Content-Type": "application/json"},
        )
        return json.loads(urllib.request.urlopen(req, timeout=20).read().decode())

    for name, pk in pubkeys.items():
        try:
            sol = call("getBalance", [pk])["result"]["value"] / 1e9
            bal = {"SOL": round(sol, 6)}
            for label, mint in mints.items():
                r = call("getTokenAccountsByOwner", [pk, {"mint": mint}, {"encoding": "jsonParsed"}])
                v = r["result"]["value"]
                bal[label] = float(
                    v[0]["account"]["data"]["parsed"]["info"]["tokenAmount"]["uiAmountString"]
                ) if v else 0.0
            out[name] = {"pubkey": pk, **bal}
        except Exception as exc:  # noqa: BLE001
            out[name] = {"pubkey": pk, "error": str(exc)[:120]}
    return out


def _cmd_fund(args: argparse.Namespace) -> int:
    from .gate_fund import withdraw_to_solana

    if not args.env_file:
        print("请指定 --env-file 或设置 GATE_ENV_FILE", file=sys.stderr)
        return 2
    res = withdraw_to_solana(
        amount=args.amount,
        address=args.address,
        env_file=args.env_file,
        dry_run=not args.execute,
    )
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0 if res.get("ok") else 1


def _cmd_gate_diag(args: argparse.Namespace) -> int:
    """体检所有已知 Gate 账户：uid / 余额 / 持仓 / 提现权限层级。"""
    from .gate_fund import KNOWN_ACCOUNTS, diagnose

    if not KNOWN_ACCOUNTS:
        print("[]")
        print(
            "[paygem] 未配置 GATE_KNOWN_ACCOUNTS（格式：label:/path/to/key.env[:live]）",
            file=sys.stderr,
        )
        return 0
    rows = []
    for _uid, prof in KNOWN_ACCOUNTS.items():
        try:
            d = diagnose(prof["env"])
            d["label"] = prof["label"]
            d["is_live"] = prof["is_live"]
        except Exception as exc:  # noqa: BLE001
            d = {"env": prof["env"], "label": prof["label"], "error": str(exc)[:160]}
        rows.append(d)
    print(json.dumps(rows, indent=2, ensure_ascii=False))
    return 0


def _cmd_gate_probe(args: argparse.Namespace) -> int:
    """提现权限探针：用 0.5U（低于最小额）区分「无权限」与「被安全策略拦」。"""
    from .gate_fund import probe_withdraw_permission

    if not args.env_file:
        print("请指定 --env-file 或设置 GATE_ENV_FILE", file=sys.stderr)
        return 2
    res = probe_withdraw_permission(args.env_file, args.address)
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0 if res.get("verdict") != "no_withdraw_write_permission" else 2


def _cmd_gate_transfer(args: argparse.Namespace) -> int:
    """现货 ↔ 合约 划转；实盘账户默认拒绝抽保证金。"""
    from .gate_fund import transfer

    if not args.env_file:
        print("请指定 --env-file 或设置 GATE_ENV_FILE", file=sys.stderr)
        return 2
    res = transfer(
        env_file=args.env_file,
        amount=args.amount,
        src=args.src,
        dst=args.dst,
        allow_live_drain=args.allow_live_drain,
    )
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0 if res.get("ok") else 1


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="paygem", description="pay.sh Gemini embedding 高并发通道池")
    p.add_argument("--config", default=None, help="paygem.json 路径")
    sub = p.add_subparsers(dest="cmd", required=True)

    sp = sub.add_parser("serve", help="启动 OpenAI 兼容服务")
    sp.add_argument("--host")
    sp.add_argument("--port", type=int)
    sp.add_argument("--model")
    sp.add_argument(
        "--engine",
        choices=["auto", "rust", "python"],
        default="auto",
        help="服务端内核（auto=优先使用已编译的 paygem-rs 原生单二进制，回退 Python）",
    )
    sp.add_argument("--verbose", action="store_true", help="启动时打印完整体检结果")
    g = sp.add_mutually_exclusive_group()
    g.add_argument(
        "--auto-proxy",
        dest="auto_proxy",
        action="store_true",
        default=None,
        help="自动托管 USDT 过滤代理（默认：网关非本机时开启）",
    )
    g.add_argument(
        "--no-auto-proxy",
        dest="auto_proxy",
        action="store_false",
        default=None,
        help="不启动内置代理（网关已是本地代理，或你自建了）",
    )
    sp.set_defaults(func=_cmd_serve)

    sp = sub.add_parser("embed", help="一次性嵌入")
    sp.add_argument("text", nargs="*")
    sp.add_argument("--model")
    sp.add_argument("--dim", type=int)
    sp.add_argument("--show-vectors", action="store_true")
    sp.set_defaults(func=_cmd_embed)

    sp = sub.add_parser("doctor", help="体检（人话诊断，缺什么给什么修复命令）")
    sp.add_argument("--json", action="store_true", help="输出机器可读 JSON")
    sp.add_argument("--probe", action="store_true", help="额外走网关探测定价（6 次网络往返）")
    sp.set_defaults(func=_cmd_doctor)

    sp = sub.add_parser("channels", help="通道池状态")
    sp.set_defaults(func=_cmd_channels)

    sp = sub.add_parser("fund", help="Gate → Solana 提现")
    sp.add_argument("--amount", type=float, required=True)
    sp.add_argument("--address", required=True)
    sp.add_argument("--env-file", default=os.environ.get("GATE_ENV_FILE", ""), help="Gate API key .env 路径（也可用 GATE_ENV_FILE）")
    sp.add_argument("--execute", action="store_true", help="真正提交（默认 dry-run）")
    sp.set_defaults(func=_cmd_fund)

    sp = sub.add_parser("gate-diag", help="体检所有已知 Gate 账户（uid/余额/持仓/提现权限）")
    sp.set_defaults(func=_cmd_gate_diag)

    sp = sub.add_parser("gate-probe", help="提现权限探针（0.5U 低于最小额，不出款）")
    sp.add_argument("--address", required=True)
    sp.add_argument("--env-file", default=os.environ.get("GATE_ENV_FILE", ""), help="Gate API key .env 路径（也可用 GATE_ENV_FILE）")
    sp.set_defaults(func=_cmd_gate_probe)

    sp = sub.add_parser("gate-transfer", help="现货 ↔ 合约 划转（实盘账户默认拒绝抽保证金）")
    sp.add_argument("--amount", type=float, required=True)
    sp.add_argument("--src", choices=["spot", "futures"], required=True)
    sp.add_argument("--dst", choices=["spot", "futures"], required=True)
    sp.add_argument("--env-file", default=os.environ.get("GATE_ENV_FILE", ""), help="Gate API key .env 路径（也可用 GATE_ENV_FILE）")
    sp.add_argument("--allow-live-drain", action="store_true", help="允许从有活仓的实盘账户抽保证金")
    sp.set_defaults(func=_cmd_gate_transfer)

    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":
    sys.exit(main())
