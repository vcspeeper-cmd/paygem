"""session_pool 配置块测试。

池规模是**配置驱动**的（4 只是基线，不是硬编码）：
1. ``paygem.json`` 的 ``session_pool`` 块是唯一事实来源；
2. 环境变量 ``PAYGEM_SESSION_POOL_MIN/MAX`` 覆盖 json（与其它 PAYGEM_* 一致）；
3. 非法值不炸，且永远满足 ``1 <= min <= max``。
"""

from __future__ import annotations

import json

import pytest

from paygem.config import SessionPoolConfig, load_settings


def _write(tmp_path, cfg: dict):
    p = tmp_path / "paygem.json"
    p.write_text(json.dumps(cfg), encoding="utf-8")
    return p


def test_defaults_are_baseline_4_ceiling_8():
    c = SessionPoolConfig()
    assert (c.min, c.max) == (4, 8)
    assert c.grow_backoff_s == 60.0 and c.grow_settle_s == 20.0


def test_json_block_is_loaded(tmp_path):
    p = _write(
        tmp_path,
        {
            "session_pool": {
                "min": 2,
                "max": 12,
                "grow_backoff_s": 30,
                "grow_settle_s": 5,
                "grow_max_fails": 3,
            }
        },
    )
    s = load_settings(p)
    assert (s.session_pool.min, s.session_pool.max) == (2, 12)
    assert s.session_pool.grow_backoff_s == 30.0
    assert s.session_pool.grow_settle_s == 5.0
    assert s.session_pool.grow_max_fails == 3


def test_env_overrides_json(tmp_path, monkeypatch):
    p = _write(tmp_path, {"session_pool": {"min": 4, "max": 8}})
    monkeypatch.setenv("PAYGEM_SESSION_POOL_MIN", "6")
    monkeypatch.setenv("PAYGEM_SESSION_POOL_MAX", "16")
    s = load_settings(p)
    assert (s.session_pool.min, s.session_pool.max) == (6, 16)


def test_env_max_wins_over_json_min(tmp_path, monkeypatch):
    """矛盾时 max 优先 —— 它是资金护栏，不能因为 min 更大就多锁钱。"""
    p = _write(tmp_path, {"session_pool": {"min": 4, "max": 8}})
    monkeypatch.setenv("PAYGEM_SESSION_POOL_MAX", "1")
    s = load_settings(p)
    assert s.session_pool.min == 1 and s.session_pool.max == 1


def test_max_is_clamped_to_safety_ceiling(tmp_path):
    """max 写错一个 0（800）不能真的去开 800 条 session。"""
    from paygem.config import SESSION_POOL_CEIL

    p = _write(tmp_path, {"session_pool": {"min": 2, "max": 800}})
    s = load_settings(p)
    assert s.session_pool.max == SESSION_POOL_CEIL
    assert s.session_pool.min == 2


def test_illegal_values_fall_back_safely(tmp_path):
    p = _write(tmp_path, {"session_pool": {"min": "abc", "max": None}})
    s = load_settings(p)
    # 非法值 → 回落到默认，绝不把进程带崩
    assert (s.session_pool.min, s.session_pool.max) == (4, 8)


def test_repo_config_is_valid():
    """仓库里的生产配置必须能被解析，且 min<=max。"""
    s = load_settings("/opt/paygem/paygem.json")
    assert 1 <= s.session_pool.min <= s.session_pool.max


@pytest.mark.parametrize("lo,hi", [(0, 0), (5, 2), (-3, 1)])
def test_invariants(lo, hi):
    c = SessionPoolConfig(min=lo, max=hi)
    assert c.min >= 1
    assert c.max >= c.min


# ---------------------------------------------------------------------------
# 代理侧（scripts/usdt_challenge_proxy.py）的池规模校验
#
# 为什么单独测：代理是真正决定「开几条 session」的地方，而每条 session 押
# 0.25 USDT。一个笔误（min=99/max=1）如果被"宽容修正"成 99/99，就是
# 24.75 USDT 被锁死。这里的语义是：非法 → 整层忽略 + 报警，绝不静默放行。
# ---------------------------------------------------------------------------


def _load_proxy():
    """真实实现已移入包内（``paygem/usdt_proxy.py``），直接复用同一份。"""
    from paygem import usdt_proxy

    return usdt_proxy


@pytest.fixture()
def proxy(tmp_path, monkeypatch):
    mod = _load_proxy()
    monkeypatch.setattr(mod, "SESSION_FILE", str(tmp_path / "session-cache.json"))
    monkeypatch.setattr(mod, "SESSION_POOL_MIN", 4)
    monkeypatch.setattr(mod, "SESSION_POOL_MAX", 8)
    monkeypatch.setattr(mod, "SESSION_POOL_CEIL", 64)
    monkeypatch.setattr(mod, "_POOL_SRC", "default")
    return mod


def test_proxy_accepts_sane_config(proxy):
    assert proxy._apply_pool_size(3, 7, "json") is True
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (3, 7)
    assert proxy._POOL_SRC == "json"


def test_proxy_rejects_inverted_min_max(proxy):
    """min=99/max=1 这种笔误必须整层拒绝，绝不能"修正"成 99/99。"""
    assert proxy._apply_pool_size(99, 1, "json") is False
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (4, 8)
    assert proxy._POOL_SRC == "default"


def test_proxy_rejects_nonpositive(proxy):
    assert proxy._apply_pool_size(0, 0, "json") is False
    assert proxy._apply_pool_size(-3, 5, "json") is False
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (4, 8)


def test_proxy_rejects_garbage(proxy):
    assert proxy._apply_pool_size("abc", None, "json") is False
    assert proxy._apply_pool_size(None, None, "json") is True  # 全 None = 空层，无副作用
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (4, 8)
    # 空层不能污染溯源（否则日志永远显示 'cli'）
    assert proxy._POOL_SRC == "default"


def test_proxy_clamps_max_to_ceiling(proxy):
    assert proxy._apply_pool_size(2, 999, "json") is True
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (2, 64)


def test_proxy_rejects_min_above_ceiling(proxy):
    assert proxy._apply_pool_size(200, 300, "json") is False
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (4, 8)


def test_proxy_min_only_lifts_max(proxy):
    """只给 min 且大于当前 max → max 提上来（min 是用户的硬要求）。"""
    assert proxy._apply_pool_size(12, None, "env") is True
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (12, 12)
    assert proxy._POOL_SRC == "env"


def test_proxy_max_only_drops_min(proxy):
    """只给 max 且小于当前 min → min 降下来（max 是资金护栏，优先满足）。"""
    assert proxy._apply_pool_size(None, 1, "cli") is True
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (1, 1)


def test_proxy_layering_json_then_env_then_cli(proxy):
    proxy._apply_pool_size(2, 6, "json")
    proxy._apply_pool_size("9", None, "env")
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (9, 9)
    proxy._apply_pool_size(None, 20, "cli")
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (9, 20)
    assert proxy._POOL_SRC == "cli"


def test_proxy_bad_layer_keeps_previous(proxy):
    proxy._apply_pool_size(2, 6, "json")
    assert proxy._apply_pool_size(99, 1, "env") is False
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (2, 6)
    assert proxy._POOL_SRC == "json"


def test_proxy_pool_cfg_block(proxy):
    """完整 session_pool 块：min/max + 退避参数，非法字段各自独立回落。"""
    proxy._apply_pool_cfg(
        {"min": 3, "max": 5, "grow_backoff_s": 30, "grow_settle_s": "oops", "grow_max_fails": 4},
        "json",
    )
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (3, 5)
    assert proxy.GROW_BACKOFF_S == 30.0
    assert proxy.GROW_SETTLE_S == 20.0   # 非法 → 保持默认
    assert proxy.GROW_MAX_FAILS == 4


def test_proxy_pool_cfg_non_dict_is_noop(proxy):
    proxy._apply_pool_cfg(None, "json")
    proxy._apply_pool_cfg([], "json")
    proxy._apply_pool_cfg("x", "json")
    assert (proxy.SESSION_POOL_MIN, proxy.SESSION_POOL_MAX) == (4, 8)
