"""paygem — pay.sh MPP 网关上的 Gemini Embedding 高并发通道池。

核心事实（2026-11-27 实测，非推测）：
  * pay.sh 的 Gemini 网关对 ``gemini-embedding-2`` / ``gemini-embedding-2-preview``
    / ``gemini-embedding-001`` 的 ``embedContent`` 与 ``batchEmbedContents``
    定价为 ``price_usd = 0.0 / 1M tokens``。
  * 网关仍强制先开一个 MPP session（Solana 支付通道，最低 0.25 USDT 押金，
    feePayer 由 pay.sh 运营方代付），session 一旦打开，上述端点即零单价。
  * 因此"额度"不烧钱：**通道上限 = 并发上限**，不是金额上限。
"""

__version__ = "0.1.0"

from .config import Settings, ChannelConfig, load_settings  # noqa: F401
from .channels import Channel, ChannelPool  # noqa: F401
from .client import EmbeddingClient, EmbeddingResult  # noqa: F401

__all__ = [
    "__version__",
    "Settings",
    "ChannelConfig",
    "load_settings",
    "Channel",
    "ChannelPool",
    "EmbeddingClient",
    "EmbeddingResult",
]
