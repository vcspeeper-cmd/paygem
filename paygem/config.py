"""paygem 配置：网关地址、通道池、服务端参数。

优先级：环境变量 ``PAYGEM_*`` > ``paygem.json``（按 cwd / 仓库 / ~/.config 定位）> 内置默认值。
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

from .gemini import check_dim

DEFAULT_GATEWAY = "https://generativelanguage.google.gateway-402.com"
DEFAULT_MODEL = "gemini-embedding-2"
EMBED_MODELS: tuple[str, ...] = (
    "gemini-embedding-2",
    "gemini-embedding-2-preview",
    "gemini-embedding-001",
)

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_PAY_BIN = str(ROOT / "bin" / "pay")
DEFAULT_CONFIG_FILE = ROOT / "paygem.json"

# session 池的安全护栏（不是池规模本身）：每条 session 押 0.25 USDT，
# 配置里写错一个 0 就是几十 USDT 被锁。上限可配，但超过它的值一律钳住。
SESSION_POOL_CEIL = int(os.environ.get("PAYGEM_SESSION_POOL_CEIL", "64") or 64)


def _default_pay_bin() -> str:
    """仓库内 bin/pay 存在就用绝对路径，否则交给 PATH 查找。

    pip 安装场景下 ``ROOT`` 是 site-packages，``bin/pay`` 不存在，写死绝对
    路径会让用户第一次跑就报「找不到 pay」。写 ``"pay"`` 则走 ``shutil.which``。
    """
    if os.path.isfile(DEFAULT_PAY_BIN):
        return DEFAULT_PAY_BIN
    return "pay"


@dataclass
class ChannelConfig:
    """一条通道 = 一个 pay 账户 = 一个 MPP session 身份。

    ``max_concurrency`` 是该通道的并发上限，``rate_per_sec`` 是滑动窗口速率上限。
    由于 embedding 单价为 0，这两项就是真正的"通道上限"。
    """

    name: str
    account: str | None = None
    max_concurrency: int = 32
    rate_per_sec: float = 25.0
    weight: float = 1.0

    def __post_init__(self) -> None:
        if self.account is None:
            self.account = self.name
        self.max_concurrency = max(1, int(self.max_concurrency))
        self.rate_per_sec = max(0.1, float(self.rate_per_sec))
        self.weight = max(0.01, float(self.weight))


@dataclass
class SessionPoolConfig:
    """MPP session 凭证池规模（402 挑战代理消费，serve 侧只做校验/透传）。

    网关对**单条** session 严格串行（并发打同一条回 402
    ``session_capacity_reserved``），所以池里每条凭证 = 1 条上游并发。
    每条锁 0.25 USDT 押金（可退），因此 ``max`` 就是本进程的上游并发上限，
    同时受自由 USDT / 0.25 约束。

    ``min`` 是基线：饱和时优先补到这么多。``max`` 是上限：全忙且未达上限时
    才放行一条未认证请求去开新 session。开不出来（押金不足）退避
    ``grow_backoff_s``；``grow_settle_s`` 是扩容后的观察窗口。
    """

    min: int = 4
    max: int = 8
    grow_backoff_s: float = 60.0
    grow_settle_s: float = 20.0
    grow_max_fails: int = 2

    def __post_init__(self) -> None:
        lo, hi = int(self.min), int(self.max)
        if lo < 1 or hi < 1:
            # 非法（0/负数）：整体回落默认基线
            lo, hi = 4, 8
        if hi < lo:
            # max 是资金护栏（每条 session 押 0.25 USDT）：
            # 矛盾时永远优先满足 max，绝不因为 min 更大就多锁钱。
            lo = hi
        self.min = min(SESSION_POOL_CEIL, lo)
        self.max = min(SESSION_POOL_CEIL, hi)
        self.grow_backoff_s = max(1.0, float(self.grow_backoff_s))
        self.grow_settle_s = max(1.0, float(self.grow_settle_s))
        self.grow_max_fails = max(1, int(self.grow_max_fails))


@dataclass
class Settings:
    gateway: str = DEFAULT_GATEWAY
    pay_bin: str = field(default_factory=_default_pay_bin)
    model: str = DEFAULT_MODEL
    batch_size: int = 100
    timeout_s: float = 180.0
    cache_size: int = 200_000
    host: str = "127.0.0.1"
    port: int = 8790
    api_key: str | None = None
    output_dimensionality: int | None = None
    channels: list[ChannelConfig] = field(default_factory=list)
    # 传给 pay CLI 的 Solana RPC（session 状态查询/开通道模拟都走它）。
    # 空 = 用 pay 内置默认；实测 mainnet-beta 38ms / metaplex 7ms / publicnode 119ms。
    rpc_url: str = ""
    # 服务端同时在处理的请求上限（超出直接 503，避免线程爆炸）。
    max_inflight: int = 128
    # 请求级去重：相同文本的并发请求合并成一次上游调用。
    dedup_inflight: bool = True
    # 跨请求批聚合：把 N 个请求的文本合成 M 个上游 batch。
    # 这是把 session 开启次数从 O(请求数) 降到 O(批次数) 的唯一手段
    # （每次 pay fetch = 一次 402 + 一次链上 session open ≈ 765ms）。
    aggregate_enabled: bool = False
    aggregate_linger_ms: float = 20.0   # 收集窗口：首个条目启动计时，不重置
    aggregate_max_batch: int = 100      # 单批上限（Gemini batchEmbedContents 上限）
    aggregate_workers: int = 8          # 同时在飞的上游 batch 数
    aggregate_queue_depth: int = 64     # 有界队列深度（背压）
    # 成本护栏：每个上游 session 押 0.25 USDT（实测），只服务 1 次 pay fetch。
    # 凑不够 aggregate_min_batch 条就继续等，最多等到 aggregate_max_wait_ms。
    aggregate_min_batch: int = 1
    aggregate_max_wait_ms: float = 0.0
    # session 凭证池（由 paygem/usdt_proxy.py 消费）。
    # 池规模是配置驱动的，绝不硬编码 —— 4 只是基线，不是天花板。
    session_pool: SessionPoolConfig = field(default_factory=SessionPoolConfig)

    def channel_cfgs(self) -> list[ChannelConfig]:
        if self.channels:
            return self.channels
        return [ChannelConfig(name="paygem")]


def _env(name: str, default=None):
    v = os.environ.get(name)
    return default if v is None or v == "" else v


def example_config() -> dict:
    """首次启动自动落盘的配置模板。

    刻意只放**用户真正需要改的**几项，其余用内置默认值。``_doc*`` 键会被
    :func:`load_settings` 忽略（它只按白名单取键），纯粹给人看。
    """
    return {
        "_doc": (
            "paygem 配置（首次启动自动生成）。删掉本文件即恢复内置默认值。"
            "只想快速跑起来：改 gateway 和 session_pool.max 两项就够。"
        ),
        "gateway": DEFAULT_GATEWAY,
        "pay_bin": _default_pay_bin(),
        "model": DEFAULT_MODEL,
        "host": "127.0.0.1",
        "port": 8790,
        "api_key": None,
        "_doc_api_key": "null = 不校验（仅本机）。对外暴露必须设随机串，否则任何人都能烧你的钱。",
        "max_inflight": 128,
        "_doc_max_inflight": "同时在处理的 HTTP 请求上限，超出直接 503。New API 等客户端并发建议 >=128，并发排队交给 session_pool 优雅调度而非门口直接 503 拒掉。",
        "aggregate_enabled": False,
        "_doc_aggregate": "跨请求批聚合：把 N 个请求合成 M 个上游 batch，吞吐不够再开。",
        "aggregate_linger_ms": 20.0,
        "aggregate_max_batch": 100,
        "aggregate_workers": 8,
        "aggregate_queue_depth": 64,
        "session_pool": {
            "min": 4,
            "max": 8,
            "_doc": (
                "MPP session 池。每条锁 0.25 USDT 押金（可退），max 就是上游并发上限。"
                "资金不足会自动停在能负担的条数，不会报错。"
            ),
            "grow_backoff_s": 60.0,
            "grow_settle_s": 20.0,
            "grow_max_fails": 2,
        },
    }


def _bootstrap_config(path: Path) -> None:
    """首次启动自动落一份带说明的配置。只读文件系统等失败一律静默降级。"""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(example_config(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        print(
            f"[paygem] 已生成默认配置 {path}（删掉它即恢复内置默认值）",
            flush=True,
        )
    except OSError as exc:
        print(
            f"[paygem] 无法写入 {path}（{exc}），本次使用内置默认值",
            flush=True,
        )


def _session_pool_cfg(raw_cfg) -> SessionPoolConfig:
    """装配 session 池配置：JSON 块 < 环境变量。非法值一律回落到默认。

    任何字段写坏（字符串、null、负数）都不能把进程带崩 —— 池规模写错最多
    退化成默认基线，不该让整个服务起不来。
    """
    base = SessionPoolConfig()

    def _build(src: dict, prev: SessionPoolConfig) -> SessionPoolConfig:
        def _pick(key: str, fallback):
            v = src.get(key)
            return fallback if v is None else v

        return SessionPoolConfig(
            min=_pick("min", prev.min),
            max=_pick("max", prev.max),
            grow_backoff_s=_pick("grow_backoff_s", prev.grow_backoff_s),
            grow_settle_s=_pick("grow_settle_s", prev.grow_settle_s),
            grow_max_fails=_pick("grow_max_fails", prev.grow_max_fails),
        )

    if isinstance(raw_cfg, dict):
        try:
            base = _build(raw_cfg, base)
        except (TypeError, ValueError):
            base = SessionPoolConfig()

    env_cfg = {
        k: v
        for k, v in (
            ("min", _env("PAYGEM_SESSION_POOL_MIN")),
            ("max", _env("PAYGEM_SESSION_POOL_MAX")),
        )
        if v is not None
    }
    if env_cfg:
        try:
            base = _build(env_cfg, base)
        except (TypeError, ValueError):
            pass
    return base


def _writable_parent(p: Path) -> bool:
    """``p`` 的最近已存在祖先目录是否可写（不创建任何目录）。"""
    d = p.parent
    while not d.exists() and d != d.parent:
        d = d.parent
    return d.exists() and os.access(d, os.W_OK)


def _resolve_config_path() -> Path:
    """找配置文件位置。开源用户的机器布局千差万别：

    1. ``PAYGEM_CONFIG`` 显式指定（最高优先，多实例/测试用）；
    2. 仓库根 ``ROOT/paygem.json``（git clone 场景，与历史行为一致）；
    3. 当前工作目录 ``./paygem.json``（在任意目录跑）；
    4. ``~/.config/paygem/paygem.json``（pip 安装场景 —— 此时 ``ROOT`` 是
       site-packages，通常不可写）。

    都不存在时返回第一个**可写**的位置，让首次 serve 能把配置落下来。
    """
    env = _env("PAYGEM_CONFIG")
    if env:
        return Path(env)
    candidates = [
        DEFAULT_CONFIG_FILE,
        Path.cwd() / "paygem.json",
        Path.home() / ".config" / "paygem" / "paygem.json",
    ]
    for p in candidates:
        if p.exists():
            return p
    for p in candidates:
        if _writable_parent(p):
            return p
    return DEFAULT_CONFIG_FILE


def load_settings(config_file: str | os.PathLike | None = None) -> Settings:
    """从 JSON 配置文件 + 环境变量装配 :class:`Settings`。

    配置文件不存在时：若用户**没显式指定**路径，自动落一份带说明的
    ``paygem.json`` —— 这就是「零配置」：clone 下来直接 ``paygem serve``
    即可，不用先读文档抄配置。显式指定路径说明用户自己管那份文件，不自动
    生成（避免在别人的目录里乱写）。
    """
    explicit = config_file is not None
    path = Path(config_file) if explicit else _resolve_config_path()
    raw: dict = {}
    if path.exists():
        try:
            raw = json.loads(path.read_text("utf-8"))
        except Exception:
            raw = {}
    elif not explicit:
        _bootstrap_config(path)

    channels: list[ChannelConfig] = []
    for item in raw.get("channels", []):
        channels.append(
            ChannelConfig(
                name=item["name"],
                account=item.get("account"),
                max_concurrency=item.get("max_concurrency", 32),
                rate_per_sec=item.get("rate_per_sec", 25.0),
                weight=item.get("weight", 1.0),
            )
        )

    env_channels = _env("PAYGEM_CHANNELS")
    if env_channels:
        channels = [
            ChannelConfig(name=n.strip(), account=n.strip())
            for n in env_channels.split(",")
            if n.strip()
        ]

    s = Settings(
        gateway=_env("PAYGEM_GATEWAY", raw.get("gateway", DEFAULT_GATEWAY)),
        pay_bin=_env("PAYGEM_PAY_BIN", raw.get("pay_bin", _default_pay_bin())),
        model=_env("PAYGEM_MODEL", raw.get("model", DEFAULT_MODEL)),
        batch_size=int(_env("PAYGEM_BATCH_SIZE", raw.get("batch_size", 100))),
        timeout_s=float(_env("PAYGEM_TIMEOUT_S", raw.get("timeout_s", 180.0))),
        cache_size=int(_env("PAYGEM_CACHE_SIZE", raw.get("cache_size", 200_000))),
        host=_env("PAYGEM_HOST", raw.get("host", "127.0.0.1")),
        port=int(_env("PAYGEM_PORT", raw.get("port", 8790))),
        api_key=_env("PAYGEM_API_KEY", raw.get("api_key")),
        output_dimensionality=raw.get("output_dimensionality"),
        channels=channels,
        rpc_url=_env("PAYGEM_RPC_URL", raw.get("rpc_url", "")),
        max_inflight=int(_env("PAYGEM_MAX_INFLIGHT", raw.get("max_inflight", 128))),
        dedup_inflight=str(
            _env("PAYGEM_DEDUP", raw.get("dedup_inflight", True))
        ).lower() not in ("0", "false", "no", ""),
        aggregate_enabled=str(
            _env("PAYGEM_AGGREGATE", raw.get("aggregate_enabled", False))
        ).lower() not in ("0", "false", "no", ""),
        aggregate_linger_ms=float(
            _env("PAYGEM_AGGREGATE_LINGER_MS", raw.get("aggregate_linger_ms", 20.0))
        ),
        aggregate_max_batch=int(
            _env("PAYGEM_AGGREGATE_MAX_BATCH", raw.get("aggregate_max_batch", 100))
        ),
        aggregate_workers=int(
            _env("PAYGEM_AGGREGATE_WORKERS", raw.get("aggregate_workers", 8))
        ),
        aggregate_queue_depth=int(
            _env("PAYGEM_AGGREGATE_QUEUE_DEPTH", raw.get("aggregate_queue_depth", 64))
        ),
        aggregate_min_batch=int(
            _env("PAYGEM_AGGREGATE_MIN_BATCH", raw.get("aggregate_min_batch", 1))
        ),
        aggregate_max_wait_ms=float(
            _env("PAYGEM_AGGREGATE_MAX_WAIT_MS", raw.get("aggregate_max_wait_ms", 0.0))
        ),
        session_pool=_session_pool_cfg(raw.get("session_pool")),
    )
    if s.model not in EMBED_MODELS:
        s.model = DEFAULT_MODEL
    # 只允许 3072 维：配置里写了别的维度直接启动失败，不要静默降级。
    if s.output_dimensionality is not None:
        s.output_dimensionality = check_dim(s.output_dimensionality)
    return s
