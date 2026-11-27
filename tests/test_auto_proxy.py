"""内嵌 USDT 过滤代理 + ``serve`` 自动托管的行为契约。

这些测试锁死三件开源化必须成立的事：
1. 网关是远端时 ``serve`` 自动起代理，并把 gateway 指到本地端口 —— 用户一条命令就能用；
2. 网关已经是本地时**不重复启动**（生产用 systemd 托管代理，不能被抢端口）；
3. 代理的路径默认值不再硬编码 ``/opt/paygem``，pip 用户也能跑。
"""

from __future__ import annotations

import argparse
import json
import urllib.request

import pytest

from paygem import usdt_proxy
from paygem.cli import _build_parser, _needs_auto_proxy


@pytest.fixture()
def isolated_proxy_state(tmp_path, monkeypatch):
    """把凭证落盘指到临时目录，别碰生产 /var/lib/paygem。"""
    monkeypatch.setattr(usdt_proxy, "SESSION_FILE", str(tmp_path / "session-cache.json"))
    for k in (
        "PAYGEM_SESSION_POOL_MIN",
        "PAYGEM_SESSION_POOL_MAX",
        "PAYGEM_SESSION_FILE",
        "PAYGEM_CONFIG",
    ):
        monkeypatch.delenv(k, raising=False)
    return tmp_path


# --------------------------------------------------------------------------
# 决策：什么时候需要自动代理
# --------------------------------------------------------------------------
def test_needs_auto_proxy_only_for_remote_gateway():
    assert _needs_auto_proxy("https://generativelanguage.google.gateway-402.com") is True
    assert _needs_auto_proxy("http://127.0.0.1:8897") is False
    assert _needs_auto_proxy("http://localhost:8897") is False
    assert _needs_auto_proxy("http://[::1]:8897") is False


def test_serve_flags_default_to_autodetect():
    p = _build_parser()
    assert p.parse_args(["serve"]).auto_proxy is None
    assert p.parse_args(["serve", "--auto-proxy"]).auto_proxy is True
    assert p.parse_args(["serve", "--no-auto-proxy"]).auto_proxy is False


# --------------------------------------------------------------------------
# 内嵌启动
# --------------------------------------------------------------------------
def test_serve_in_thread_binds_ephemeral_port_and_serves_pool(isolated_proxy_state):
    server, port = usdt_proxy.serve_in_thread(port=0, upstream="http://127.0.0.1:1")
    try:
        assert port > 0
        assert port != 8897, "不能抢占常用的 8897，否则和 systemd 托管的代理撞车"
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/__pool", timeout=5) as r:
            body = json.loads(r.read().decode())
        assert body["pool_max"] >= 1
        # 来源可能是 "default" / "env" / "cli" / "<配置文件>:session_pool"
        assert isinstance(body["pool_src"], str) and body["pool_src"]
        assert "keys" in body and "stats" in body
    finally:
        server.shutdown()
        server.server_close()


# --------------------------------------------------------------------------
# 路径默认值：不再硬编码 /opt/paygem
# --------------------------------------------------------------------------
def test_default_session_file_honors_env(monkeypatch, tmp_path):
    monkeypatch.setenv("PAYGEM_SESSION_FILE", str(tmp_path / "x.json"))
    assert usdt_proxy._default_session_file() == str(tmp_path / "x.json")


def test_default_session_file_falls_back_when_system_dir_unwritable(monkeypatch, tmp_path):
    monkeypatch.delenv("PAYGEM_SESSION_FILE", raising=False)
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))

    def deny(*_a, **_kw):
        raise OSError(13, "Permission denied")

    monkeypatch.setattr(usdt_proxy.os, "makedirs", deny)
    got = usdt_proxy._default_session_file()
    assert got == str(tmp_path / "state" / "paygem" / "session-cache.json")


def test_default_config_path_honors_env(monkeypatch, tmp_path):
    monkeypatch.setenv("PAYGEM_CONFIG", str(tmp_path / "paygem.json"))
    assert usdt_proxy._default_config_path() == str(tmp_path / "paygem.json")


# --------------------------------------------------------------------------
# serve 的两条分支
# --------------------------------------------------------------------------
def _serve_args(auto_proxy):
    return argparse.Namespace(
        config=None, host=None, port=None, model=None, verbose=False, auto_proxy=auto_proxy, engine="python"
    )


def _patch_serve_shell(monkeypatch):
    """把 load_settings / diagnose / serve 都换成桩，只观察 gateway 是否被改写。"""
    from paygem import cli, doctor, server
    from paygem.config import Settings

    settings = Settings()
    settings.gateway = "https://generativelanguage.google.gateway-402.com"
    monkeypatch.setattr(cli, "load_settings", lambda _cfg: settings)
    monkeypatch.setattr(doctor, "diagnose", lambda *a, **kw: [])
    captured = {}
    monkeypatch.setattr(server, "serve", lambda s: captured.update(gateway=s.gateway))
    return captured


def test_cmd_serve_without_auto_proxy_keeps_gateway(monkeypatch):
    from paygem import cli

    captured = _patch_serve_shell(monkeypatch)
    assert cli._cmd_serve(_serve_args(auto_proxy=False)) == 0
    assert captured["gateway"] == "https://generativelanguage.google.gateway-402.com"


def test_cmd_serve_auto_proxy_points_gateway_at_local(isolated_proxy_state, monkeypatch):
    from paygem import cli

    captured = _patch_serve_shell(monkeypatch)

    started = {}
    real = usdt_proxy.serve_in_thread

    def wrap(**kw):
        srv, port = real(**kw)
        started["srv"], started["port"] = srv, port
        return srv, port

    monkeypatch.setattr(usdt_proxy, "serve_in_thread", wrap)
    try:
        assert cli._cmd_serve(_serve_args(auto_proxy=None)) == 0
        assert captured["gateway"] == f"http://127.0.0.1:{started['port']}"
        assert started["port"] != 8897
    finally:
        if "srv" in started:
            started["srv"].shutdown()
            started["srv"].server_close()


def test_reload_pool_updates_limits_without_dropping_sessions(isolated_proxy_state, tmp_path):
    """SIGHUP 热重载等价入口 reload_pool()：刷新阈值但不丢已有内存 session。"""
    cfg = tmp_path / "paygem.json"
    cfg.write_text(json.dumps({"session_pool": {"min": 2, "max": 4}}), encoding="utf-8")
    args = usdt_proxy.build_arg_parser().parse_args(["--config", str(cfg)])
    usdt_proxy.configure(args)
    assert (usdt_proxy.SESSION_POOL_MIN, usdt_proxy.SESSION_POOL_MAX) == (2, 4)

    key = "POST /v1beta/models/x:embedContent"
    usdt_proxy._SESSION_CACHE[key] = [
        {"auth": "Payment dummy", "ts": 9999999999.0, "ch": "chan1", "lock": __import__("threading").Lock()}
    ]
    cfg.write_text(json.dumps({"session_pool": {"min": 3, "max": 6}}), encoding="utf-8")
    usdt_proxy.reload_pool()
    assert (usdt_proxy.SESSION_POOL_MIN, usdt_proxy.SESSION_POOL_MAX) == (3, 6)
    assert len(usdt_proxy._SESSION_CACHE[key]) == 1


def test_default_pay_bin_falls_back_to_pay_when_repo_bin_absent(monkeypatch, tmp_path):
    from paygem import config as C
    from paygem import doctor as D

    monkeypatch.setattr(C, "DEFAULT_PAY_BIN", str(tmp_path / "missing" / "pay"))
    assert C._default_pay_bin() == "pay"
    s = C.Settings()
    assert s.pay_bin == "pay"

    monkeypatch.setattr(D.shutil, "which", lambda name: "/usr/local/bin/pay" if name == "pay" else None)
    # _fake_pay not on disk, which("pay") returns /usr/local/bin/pay -> check_pay_bin tries running it
    fake_bin = tmp_path / "pay"
    fake_bin.write_text("#!/bin/sh\necho 'pay 0.30.0'\n", encoding="utf-8")
    fake_bin.chmod(0o755)
    monkeypatch.setattr(D.shutil, "which", lambda name: str(fake_bin) if name == "pay" else None)
    chk = D.check_pay_bin(s)
    assert chk.ok is True
    assert "0.30.0" in chk.detail
