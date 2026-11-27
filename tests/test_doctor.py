"""doctor 人话体检引擎测试。

覆盖三条路径（每条检查都必须能区分）：
1. **通过** —— ``ok=True``；
2. **失败** —— ``ok=False`` 且 ``fix`` 是可直接复制粘贴的命令；
3. **无法判定** —— ``ok=None``，绝不用「看起来 ok」骗人。

另外锁死两条设计约束：
- ``diagnose(fast=True)`` 必须跳过 ``pay account list``（实测 3.2s，serve 启动
  预检不该等它）；
- ``diagnose()`` 完整模式**只调一次** ``pay account list``（账户/预算共用）。
"""

from __future__ import annotations

import json
import os
import socket
import stat
from pathlib import Path

import pytest

from paygem import doctor as D
from paygem.config import SessionPoolConfig, Settings, load_settings


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------
def _settings(tmp_path: Path, **kw) -> Settings:
    s = Settings()
    s.pay_bin = str(tmp_path / "pay")
    s.host = "127.0.0.1"
    s.port = 0  # bind(0) 一定成功
    s.gateway = "http://127.0.0.1:1"  # 一定连不上，除非显式覆盖
    s.session_pool = SessionPoolConfig(min=4, max=8)
    for k, v in kw.items():
        setattr(s, k, v)
    return s


def _fake_pay(tmp_path: Path, *, version_rc: int = 0, executable: bool = True) -> Path:
    """造一个只会响应 ``--version`` 的假 pay 二进制。"""
    p = tmp_path / "pay"
    p.write_text(
        "#!/bin/sh\n"
        f'if [ "$1" = "--version" ]; then echo "pay 0.30.0"; exit {version_rc}; fi\n'
        f'if [ "$1" = "account" ]; then echo "mainnet:"; echo "● paygem [mainnet ABC]"; '
        'echo "    - USDT   1.02"; exit 0; fi\n'
        "exit 0\n",
        encoding="utf-8",
    )
    p.chmod(p.stat().st_mode | stat.S_IEXEC if executable else p.stat().st_mode & ~stat.S_IEXEC)
    return p


# ---------------------------------------------------------------------------
# Check 数据结构 + 渲染
# ---------------------------------------------------------------------------
def test_check_as_dict_omits_empty_fix_and_data():
    c = D.Check("x", "标题", True, "细节")
    d = c.as_dict()
    assert d == {"id": "x", "title": "标题", "ok": True, "detail": "细节"}
    assert "fix" not in d and "data" not in d


def test_check_as_dict_keeps_fix_and_data():
    c = D.Check("x", "标题", False, "细节", fix="do this", data={"k": 1})
    d = c.as_dict()
    assert d["fix"] == "do this" and d["data"] == {"k": 1}


def test_render_human_marks_three_states_and_indents_fix():
    checks = [
        D.Check("a", "通过项", True, "ok"),
        D.Check("b", "失败项", False, "坏了", fix="修它"),
        D.Check("c", "未知项", None, "不知道"),
    ]
    out = D.render_human(checks)
    assert "[✓] 通过项" in out
    assert "[✗] 失败项" in out and "→ 修它" in out
    assert "[?] 未知项" in out


def test_summarize_all_pass_mentions_serve():
    checks = [D.Check("a", "A", True, "ok")]
    assert "全部通过" in D.summarize(checks)
    assert "paygem.cli serve" in D.summarize(checks)


def test_summarize_counts_unknown_but_does_not_fail():
    checks = [D.Check("a", "A", True, "ok"), D.Check("b", "B", None, "?")]
    s = D.summarize(checks)
    assert "全部通过" in s and "1 项无法判定" in s


def test_summarize_lists_failed_titles():
    checks = [D.Check("a", "端口", False, "占"), D.Check("b", "网关", False, "断")]
    s = D.summarize(checks)
    assert "2 项需要处理" in s and "端口" in s and "网关" in s


def test_render_json_ok_is_false_on_any_failure():
    checks = [D.Check("a", "A", True, "ok"), D.Check("b", "B", False, "x")]
    assert D.render_json(checks)["ok"] is False


def test_render_json_ok_true_when_only_unknown():
    checks = [D.Check("a", "A", True, "ok"), D.Check("b", "B", None, "?")]
    assert D.render_json(checks)["ok"] is True


# ---------------------------------------------------------------------------
# check_pay_bin
# ---------------------------------------------------------------------------
def test_pay_bin_missing_gives_install_command(tmp_path, monkeypatch):
    monkeypatch.setattr(D.shutil, "which", lambda _: None)
    c = D.check_pay_bin(_settings(tmp_path))
    assert c.ok is False
    assert "install.sh" in c.fix or "curl" in c.fix


def test_pay_bin_found_in_path_is_ok_with_hint(tmp_path, monkeypatch):
    monkeypatch.setattr(D.shutil, "which", lambda _: "/usr/local/bin/pay")
    c = D.check_pay_bin(_settings(tmp_path))
    assert c.ok is True
    assert "/usr/local/bin/pay" in c.detail
    assert c.fix and "PAYGEM_PAY_BIN" in c.fix


def test_pay_bin_not_executable(tmp_path):
    p = _fake_pay(tmp_path, executable=False)
    c = D.check_pay_bin(_settings(tmp_path))
    assert c.ok is False
    assert c.fix == f"chmod +x {p}"


def test_pay_bin_runs_and_reports_version(tmp_path):
    _fake_pay(tmp_path)
    c = D.check_pay_bin(_settings(tmp_path))
    assert c.ok is True and "pay 0.30.0" in c.detail


def test_pay_bin_nonzero_exit_is_failure(tmp_path):
    _fake_pay(tmp_path, version_rc=3)
    c = D.check_pay_bin(_settings(tmp_path))
    assert c.ok is False and "退出码 3" in c.detail


# ---------------------------------------------------------------------------
# check_account（用 raw 注入，不真的跑 pay）
# ---------------------------------------------------------------------------
def test_account_with_mainnet_default(tmp_path):
    raw = "mainnet:\n● paygem [mainnet 1111EXAMPLEAccountAddr] \n    - USDT   1.02\n"
    c = D.check_account(_settings(tmp_path), raw)
    assert c.ok is True and "paygem" in c.detail


def test_account_without_mainnet_is_failure_with_setup_fix(tmp_path):
    raw = "localnet:\n● default [localnet D6PW]\n"
    c = D.check_account(_settings(tmp_path), raw)
    assert c.ok is False and c.fix.startswith("pay setup")


def test_account_exec_error_is_unknown_not_failure(tmp_path):
    c = D.check_account(_settings(tmp_path), "__ERROR__ TimeoutExpired: 60s")
    assert c.ok is None and "TimeoutExpired" in c.detail


# ---------------------------------------------------------------------------
# check_budget
# ---------------------------------------------------------------------------
def test_budget_enough_for_max(tmp_path):
    s = _settings(tmp_path)  # max=8 → need 2.00
    c = D.check_budget(s, "● paygem [mainnet X]\n    - USDT   2.50")
    assert c.ok is True and "够开 8 条" in c.detail
    assert c.data["affordable"] == 10


def test_budget_partial_is_ok_but_warns_stop(tmp_path):
    s = _settings(tmp_path)  # max=8, min=4
    c = D.check_budget(s, "    - USDT   1.02")
    assert c.ok is True
    assert "只够 4 条" in c.detail and "不会报错" in c.detail
    assert c.fix and "pay topup" in c.fix


def test_budget_not_even_one_session_is_failure(tmp_path):
    s = _settings(tmp_path)
    c = D.check_budget(s, "    - USDT   0.10")
    assert c.ok is False and "连 1 条都开不了" in c.detail
    assert c.fix and "pay topup" in c.fix


def test_budget_unreadable_is_unknown(tmp_path):
    s = _settings(tmp_path)
    c = D.check_budget(s, "● paygem [mainnet X]")
    assert c.ok is None and "读不到" in c.detail


def test_budget_need_matches_pool_max(tmp_path):
    s = _settings(tmp_path)
    s.session_pool = SessionPoolConfig(min=1, max=12)
    c = D.check_budget(s, "    - USDT   3.00")  # 12 * 0.25 = 3.00
    assert c.data["need_usdt"] == pytest.approx(3.0)
    assert c.ok is True


# ---------------------------------------------------------------------------
# check_port
# ---------------------------------------------------------------------------
def test_port_free(tmp_path):
    s = _settings(tmp_path)
    s.port = 0
    assert D.check_port(s).ok is True


def test_port_busy_suggests_next_port(tmp_path):
    s = _settings(tmp_path)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as holder:
        holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        holder.bind(("127.0.0.1", 0))
        holder.listen(1)
        s.port = holder.getsockname()[1]
        c = D.check_port(s)
    assert c.ok is False
    assert f"--port {s.port + 1}" in c.fix


# ---------------------------------------------------------------------------
# check_gateway
# ---------------------------------------------------------------------------
def test_gateway_invalid_url_is_unknown(tmp_path):
    s = _settings(tmp_path)
    s.gateway = "not-a-url"
    assert D.check_gateway(s).ok is None


def test_gateway_local_down_hints_start_proxy(tmp_path):
    s = _settings(tmp_path)
    s.gateway = "http://127.0.0.1:1"  # 1 号端口必然拒绝
    c = D.check_gateway(s)
    assert c.ok is False
    # 现在 serve 会自动托管代理，所以修复建议必须指向「一条命令」而不是 systemd 单元
    assert "paygem.cli serve" in c.fix or "paygem.usdt_proxy" in c.fix


def test_gateway_remote_down_mentions_network(tmp_path):
    s = _settings(tmp_path)
    s.gateway = "https://192.0.2.1:9"  # TEST-NET-1，必然不可达
    c = D.check_gateway(s)
    assert c.ok is False and "网络" in c.fix


# ---------------------------------------------------------------------------
# check_config_file
# ---------------------------------------------------------------------------
def test_config_unspecified_is_unknown():
    assert D.check_config_file(None).ok is None


def test_config_missing_is_unknown_with_bootstrap_hint(tmp_path):
    c = D.check_config_file(tmp_path / "nope.json")
    assert c.ok is None and "自动生成" in c.detail


def test_config_broken_json_is_failure(tmp_path):
    p = tmp_path / "bad.json"
    p.write_text("{not json", encoding="utf-8")
    c = D.check_config_file(p)
    assert c.ok is False and c.fix and ".bak" in c.fix


def test_config_valid(tmp_path):
    p = tmp_path / "ok.json"
    p.write_text(json.dumps({"port": 8790}), encoding="utf-8")
    assert D.check_config_file(p).ok is True


# ---------------------------------------------------------------------------
# diagnose 编排
# ---------------------------------------------------------------------------
def test_diagnose_fast_skips_account_list(tmp_path, monkeypatch):
    """fast=True 绝不能跑 pay account list —— 那是 3.2s 的链上查询。"""
    called = {"n": 0}

    def boom(_s):
        called["n"] += 1
        return ""

    monkeypatch.setattr(D, "_account_list_raw", boom)
    _fake_pay(tmp_path)
    checks = D.diagnose(_settings(tmp_path), None, fast=True)
    assert called["n"] == 0
    by_id = {c.id: c for c in checks}
    assert by_id["account"].ok is None and by_id["budget"].ok is None


def test_diagnose_full_calls_account_list_exactly_once(tmp_path, monkeypatch):
    """账户 + 预算必须共用一次 pay account list（否则启动/体检白等 3.2s）。"""
    called = {"n": 0}

    def fake(_s):
        called["n"] += 1
        return "mainnet:\n● paygem [mainnet X]\n    - USDT   1.02"

    monkeypatch.setattr(D, "_account_list_raw", fake)
    _fake_pay(tmp_path)
    checks = D.diagnose(_settings(tmp_path), None)
    assert called["n"] == 1
    by_id = {c.id: c for c in checks}
    assert by_id["account"].ok is True
    assert by_id["budget"].ok is True


def test_diagnose_returns_all_six_checks(tmp_path):
    _fake_pay(tmp_path)
    checks = D.diagnose(_settings(tmp_path), None, fast=True)
    assert [c.id for c in checks] == [
        "pay_bin",
        "account",
        "budget",
        "port",
        "gateway",
        "config",
    ]


def test_diagnose_probe_appends_pricing(tmp_path, monkeypatch):
    _fake_pay(tmp_path)

    def fake_probe(_s):
        return D.Check("pricing", "网关定价", True, "free")

    monkeypatch.setattr(D, "_check_pricing_probe", fake_probe)
    checks = D.diagnose(_settings(tmp_path), None, fast=True, probe=True)
    assert checks[-1].id == "pricing"


# ---------------------------------------------------------------------------
# pool_verdict：六种池状态
# ---------------------------------------------------------------------------
def test_pool_verdict_healthy():
    p = {"pool_min": 4, "pool_max": 8, "keys": {"k": {"size": 4, "busy": 1}}, "grow": {}}
    assert D.pool_verdict(p).startswith("健康")


def test_pool_verdict_empty():
    assert D.pool_verdict({"pool_min": 4, "pool_max": 8, "keys": {}, "grow": {}}).startswith("池空")


def test_pool_verdict_saturated_growing():
    p = {"pool_min": 4, "pool_max": 8, "keys": {"k": {"size": 4, "busy": 4}}, "grow": {}}
    assert "饱和" in D.pool_verdict(p)


def test_pool_verdict_below_baseline():
    p = {"pool_min": 4, "pool_max": 8, "keys": {"k": {"size": 2, "busy": 0}}, "grow": {}}
    assert "偏少" in D.pool_verdict(p)


def test_pool_verdict_grow_failure_reports_reason_and_retry():
    import time

    p = {
        "pool_min": 4,
        "pool_max": 8,
        "keys": {},
        "grow": {
            "failures": {"k": [2, "Custom:1 押金不足"]},
            "blocked_until": {"k": time.time() + 43},
        },
    }
    v = D.pool_verdict(p)
    assert "扩容失败" in v and "押金不足" in v and "自动重试" in v


def test_pool_verdict_backoff_only():
    import time

    p = {"pool_min": 4, "pool_max": 8, "keys": {}, "grow": {"blocked_until": {"k": time.time() + 30}}}
    assert "退避" in D.pool_verdict(p)


def test_pool_verdict_tolerates_garbage_payload():
    """代理返回畸形结构时不能抛异常 —— 这是只读观测端点。"""
    assert D.pool_verdict({})
    assert D.pool_verdict({"keys": {"a": "not-a-dict"}, "grow": None})


# ---------------------------------------------------------------------------
# 零配置：首次启动自动生成配置
# ---------------------------------------------------------------------------
def test_example_config_is_loadable(tmp_path):
    p = tmp_path / "paygem.example.json"
    p.write_text(
        json.dumps(load_settings.__globals__["example_config"](), ensure_ascii=False),
        encoding="utf-8",
    )
    s = load_settings(p)
    assert s.port == 8790 and s.max_inflight == 128
    assert (s.session_pool.min, s.session_pool.max) == (4, 8)


def test_bootstrap_writes_config_once(tmp_path, monkeypatch, capsys):
    target = tmp_path / "sub" / "paygem.json"
    from paygem import config as C

    monkeypatch.setattr(C, "_resolve_config_path", lambda: target)
    C.load_settings()  # 不存在 → 自动生成
    assert target.exists()
    first = target.read_text(encoding="utf-8")
    assert "_doc" in first  # 带说明，不是光秃秃的键值
    mtime = target.stat().st_mtime_ns

    C.load_settings()  # 已存在 → 不重写
    assert target.stat().st_mtime_ns == mtime

    out = capsys.readouterr().out
    assert "已生成默认配置" in out


def test_bootstrap_readonly_dir_degrades_silently(tmp_path, monkeypatch, capsys):
    """写不进去时（只读 FS / 无权限）必须降级用默认值而不是崩。

    注意：本测试以 root 跑时 chmod 0o500 挡不住写入，所以直接让
    ``Path.write_text`` 抛 ``OSError`` —— 这才是真正要覆盖的分支。
    """
    from paygem import config as C

    def deny(self, *a, **kw):  # noqa: ANN001, ANN002, ANN003
        raise OSError(30, "Read-only file system")

    monkeypatch.setattr(C.Path, "write_text", deny, raising=True)
    monkeypatch.setattr(C, "_resolve_config_path", lambda: tmp_path / "paygem.json")

    s = C.load_settings()
    assert s.port == 8790  # 默认值照常生效
    assert "无法写入" in capsys.readouterr().out


def test_resolve_config_path_prefers_existing_file(tmp_path, monkeypatch):
    """已存在的配置优先于「可写位置」—— 不能因为 cwd 可写就忽略用户已有配置。"""
    from paygem import config as C

    existing = tmp_path / "repo" / "paygem.json"
    existing.parent.mkdir()
    existing.write_text("{}", encoding="utf-8")
    monkeypatch.delenv("PAYGEM_CONFIG", raising=False)
    monkeypatch.setattr(C, "DEFAULT_CONFIG_FILE", existing)
    assert C._resolve_config_path() == existing


def test_resolve_config_path_honours_env(tmp_path, monkeypatch):
    from paygem import config as C

    monkeypatch.setenv("PAYGEM_CONFIG", str(tmp_path / "explicit.json"))
    assert C._resolve_config_path() == tmp_path / "explicit.json"


def test_resolve_config_path_falls_back_to_writable_when_nothing_exists(tmp_path, monkeypatch):
    """pip 安装场景：ROOT 在 site-packages 不可写 → 必须落到可写位置。

    root 下 ``os.access(W_OK)`` 恒为 True，所以必须伪造权限判断，否则
    这个分支永远测不到。
    """
    from paygem import config as C

    monkeypatch.delenv("PAYGEM_CONFIG", raising=False)
    bad = Path("/site-packages-immutable/paygem.json")
    monkeypatch.setattr(C, "DEFAULT_CONFIG_FILE", bad)
    monkeypatch.chdir(tmp_path)

    real_access = os.access

    def fake_access(p, mode):
        s = str(p)
        if s in ("/", "/site-packages-immutable"):
            return False
        return real_access(p, mode)

    monkeypatch.setattr(C.os, "access", fake_access)
    p = C._resolve_config_path()
    assert p == tmp_path / "paygem.json"  # 落到 cwd（可写）
