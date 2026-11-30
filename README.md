# paygem

pay.sh Gemini Embedding 高并发通道池 —— 一个通道支持大量并发，上限就是通道上限。

> 关键事实（2026-11-27 实测，`paygem doctor` 可复现）：
> pay.sh 的 Gemini 网关对 `gemini-embedding-2` / `gemini-embedding-2-preview` /
> `gemini-embedding-001` 的 `embedContent` 与 `batchEmbedContents` > **定价 `price_usd = 0.0 / 1M tokens`**。
> 网关仍要求先开一个 MPP session（Solana 支付通道，最低 **0.25 USDT** 押金，
> feePayer 由 pay.sh 运营方代付），session 打开后这些端点即零单价。
> **所以"额度"不烧钱：通道上限 = 并发上限，不是金额上限。**

---

## 新手保姆级教程：从零建钱包、充钱转账到成功调用服务

> 适用对象：**完全没接触过 Solana / pay.sh / paygem 的绝对新手**。照着从第 1 步做到第 6 步，每一步都有「做完应该看到什么」。

### 第 0 步（可选）：先注册 Gate，拿手续费返现

> 后面第 3 步要从交易所提 USDT 到 Solana，Gate 是最常用的渠道之一。如果你还没有 Gate 账户，可以走下面的**推荐链接**：你能拿到**手续费返现**，我也能拿到一点返佣 —— 双赢，不影响你使用 paygem 的任何功能。已有账户请直接跳到第 1 步。

**两步走，顺序不能反：**

| 顺序  | 做什么                                                                 | 入口                                                                                                                   |
| :---: | ---------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| **①** | 用邀请码注册 Gate，**并完成 KYC 实名认证**（不 KYC 无法提币）          | [注册 Gate（活动入口 · 手续费返现）](https://www.gate.com/campaigns/7139?ref=NYNRLXNMHZ&ref_type=132&utm_cmp=UyxiYUf5) |
| **②** | 注册并完成 KYC 后，在 **Gate App** 内使用 GateCard 邀请码开通 GateCard | [领取 GateCard](https://api-normal-v2.xtwlps.com/card/redirect?key=invite&invite_code=NYNRLXNMHZ)                      |

> 活动页打不开时的备用注册入口：[Gate 推荐注册](https://www.gatewebsite.com/zh/referral/registry?ref=NYNRLXNMHZ&ref_type=103&page=superRebate)

需要手动填写邀请码时：

```text
NYNRLXNMHZ
```

> ⚠️ **顺序很重要**：必须**先**用邀请码注册 Gate 并完成 KYC，**再**在 App 内使用 GateCard 邀请码；反过来 GateCard 邀请码会失效。

---

### 先花 30 秒搞懂原理（不怕被扣光）

1. Google 的 Gemini Embedding（`gemini-embedding-2`）在 `pay.sh` 网关上**按 token 计费是 $0.00**（不要钱）。
2. 但网关设置了「门票门槛」：必须先在 Solana 链上开一个 **MPP session（支付通道）**，每条通道锁定 **0.25 USDT 押金**。
3. **押金不是消费**：服务用完或超时关闭后可退；而且链上 Gas 费（SOL）由 `pay.sh` 运营方代付，**你钱包里只要有 USDT 就行，不需要买 SOL 当油费**（想手动往外转回钱包时才需要极少量 SOL，或直接用 `pay send`）。
4. 池里每条 session 同一瞬间只能服务 1 个请求：**开 N 条通道 = 支持 N 路真实并发 = 锁 `N × 0.25 USDT` 押金**（例如默认 `session_pool.max = 8` 最多锁 2.00 USDT；哪怕钱包里只有 0.30 USDT，也只会开 1 条，不会报错）。

---

### 第 1 步：下载仓库并一键安装

```bash
git clone <你的仓库地址或进入已有目录> /opt/paygem
cd /opt/paygem

# 安装官方 pay CLI（0.30.0）；若本机装有 Rust/cargo，会自动顺便编译原生网关 bin/paygem-rs
bash scripts/install.sh
```

验证安装成功：

```bash
./bin/pay --version
# 看到类似：pay 0.30.0
```

> 如果是无桌面的 Linux 服务器（SSH 登录），后续建钱包务必带 `--backend file`，否则会因为找不到桌面密钥环报错。

---

### 第 2 步：创建你的 Solana 收款钱包（只需要一次）

下面两种方式**二选一**：

#### 方式 A：直接新生成一个钱包（推荐新手）

```bash
# 创建一个名叫 paygem 的账户，并设为默认账户
./bin/pay account new paygem --backend file
./bin/pay account default paygem
```

> ⚠️ **安全提醒**：`--backend file` 会把私钥存在本机 `~/.config/pay/` 目录。请不要把这台机器当大额冷钱包，**只放准备用来开通道的几 USDT 即可**（比如 1 ～ 5 USDT）。

#### 方式 B：如果你已有 Solana 钱包私钥文件（`.json` 或 base58）

```bash
./bin/pay account import paygem /你的/keypair.json --backend file
./bin/pay account default paygem
```

#### 查看你的钱包收款地址（下一步转账要用）

```bash
./bin/pay account list
```

输出会像下面这样（注意看括号/地址栏里的那串 **Base58 公钥地址**，大概 43~44 位字母数字）：

```text
● paygem [mainnet] <你的Solana收款地址，例如 7xKp...9Qz>
    USDC: 0.00
    USDT: 0.00
```

把这串 **Solana 地址**完整复制下来，下一步向它转入 USDT。

---

### 第 3 步：如何给钱包转账（充入 USDT）

> ⚠️ **新手最容易转错的三件事（务必逐条核对）**：
>
> 1. **选对网络**：转账网络必须选 **Solana（SPL）**！**千万不要**选 TRC20、ERC20、BEP20、Arbitrum 或 Polygon，转错链钱到不了这个地址。
> 2. **选对币种**：转 **USDT**（`Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB`）。paygem 内置了 USDT 过滤机制，钱包里有 USDT 即可直接开通道。
> 3. **金额算对**：每开 1 条并发通道需要 **0.25 USDT**。建议新手**至少到账 0.50 ～ 2.00 USDT**（例如只开 1 ～ 2 条并发体验，到账 0.50 USDT 就够；想跑满 4 条并发到账 1.00+ USDT）。

下面提供 3 种常见转账渠道：

#### 渠道 1：从交易所提现（Binance / OKX / Gate / Bybit 等，最简单）

> 还没有 Gate 账户？先看上面的 **第 0 步**——用邀请码注册可拿手续费返现；注册后必须完成 **KYC 实名认证** 才能提币。活动入口：[Gate 活动页](https://www.gate.com/campaigns/7139?ref=NYNRLXNMHZ&ref_type=132&utm_cmp=UyxiYUf5)

1. 打开交易所 App/网页 → **资产 / 提币（Withdraw）** → 币种选 **USDT**。
2. **链上提现网络**选择 **Solana（SOL）**。
3. **提币地址**粘贴第 2 步 `pay account list` 查到的 Solana 地址（Memo/Tag 留空）。
4. **提币数量**填写：注意交易所会扣固定提现手续费（例如 Gate 走 Solana 链手续费是 `0.5 USDT`、最小提现 `1.0 USDT`，若填 `1.5`，实际到账 `1.0 USDT`；Binance/OKX 请看页面提示的「实际到账金额」，确保**实际到账 ≥ 0.25 USDT**，推荐 ≥ `1.0 USDT`）。
5. 提交并等待约 10 ～ 60 秒（Solana 链确认很快）。

#### 渠道 2：从手机/浏览器钱包转账（Phantom / OKX Web3 / Solflare）

1. 在手机或浏览器插件钱包里切换到 **Solana 主网**，确认里面有 **USDT**（以及几分钱的 SOL 作为手机钱包发交易的 Gas）。
2. 点 **发送（Send）** → 选 **USDT** → 粘贴第 2 步得到的 Solana 地址 → 输入金额（如 `1` USDT）→ 确认发送。

#### 渠道 3：使用 paygem 自带的 Gate API 自动提现脚本（仅 Gate 高级用户）

如果你刚好配置了具备**网页端提现白名单 + 提现写权限**的 Gate API Key（`GATE_ENV_FILE`）：

```bash
# 先试算（dry-run，不会真转出）
python3 -m paygem.cli fund --amount 1.5 --address <你的Solana收款地址>

# 确认到账金额 >= 0.25 USDT 后再加 --execute 提交
python3 -m paygem.cli fund --amount 1.5 --address <你的Solana收款地址> --execute
```

#### 第 3.5 步：确认钱真的到账了

等几十秒后回到终端运行：

```bash
./bin/pay account list
# 或者用 paygem 一键体检（会自动检查 bin / 钱包 / 押金预算 / 端口 / 网关）：
python3 -m paygem.cli doctor
```

看到类似输出就说明**钱到位了，随时可以开工**：

```text
  [✓] pay 命令行：/opt/paygem/bin/pay → pay 0.30.0
  [✓] Solana 账户：● paygem [mainnet <你的地址>]
  [✓] 押金预算：自由 1.00 USDT，够开 4 条（需 2.00）
  [✓] 监听端口：127.0.0.1:8792 空闲
  [✓] 上游网关：generativelanguage.google.gateway-402.com:443 可连通
```

> 如果 `doctor` 提示 `押金预算` 还是 `0.00`，先等 30 秒再跑一次；超过 3 分钟没到账请去交易所提现记录里看是否处于审核中或链上是否选成了非 Solana 网络。

---

### 第 4 步：准备配置文件（新手可先用最省钱配置）

首次运行可以直接复制示例模板：

```bash
cd /opt/paygem
cp paygem.example.json paygem.json
```

打开 `paygem.json`，新手重点只需看懂这 4 行：

- `"port": 8792`：本地监听端口（如果和别的软件冲突就改个数字，如 `8793`）。
- `"channels": [{"name": "paygem", "account": "paygem", ...}]`：里面的 `"account"` 必须等于第 2 步 `pay account list` 里的账户名（上面建的是 `paygem` 就不用改）。
- `"session_pool": { "min": 1, "max": 4, ... }`：
  - 刚开始测试、钱包里只有 `0.50～1.00 USDT` 的话，建议把 `min` 改成 `1`、`max` 改成 `2`（最多只锁 `0.50 USDT` 押金）。
  - 以后并发高了再调大（例如 `max: 8` 最多锁 `2.00 USDT`）。
- `"api_key": null`：本机 `127.0.0.1` 自用保持 `null`；**如果以后要把 `host` 改成 `0.0.0.0` 给公网访问，一定要把 `api_key` 改成一串复杂密码！**

---

### 第 5 步：启动 paygem 服务

如果你已经按照第 1 步编译出了高性能 Rust 原生网关 `./bin/paygem-rs`（推荐，内存仅几 MB）：

```bash
cd /opt/paygem
./bin/paygem-rs serve --port 8792
```

或者用统一 Python 入口（会自动优先启动 `bin/paygem-rs`，没有编译环境时自动回退到 Python 服务）：

```bash
python3 -m paygem.cli serve --port 8792
```

看到监听 `127.0.0.1:8792` 的启动日志后，**不要关掉这个终端窗口**，新开一个终端窗口进行第 6 步验证。

> 提示：如果只是自己在本机命令行试一下，不想常驻开窗口，也可以直接跑一次性命令：
> `echo "测试文本" | python3 -m paygem.cli embed --model gemini-embedding-2`

---

### 第 6 步：第一次调用服务并确认成功

在新终端里先看服务健康状态：

```bash
curl -sS http://127.0.0.1:8792/healthz
```

接着发送第一条真正的 Embedding 请求（**首次请求会自动去链上开 1 条 0.25 USDT 的 MPP 通道，耗时约 1.5~2.5 秒，属于正常现象；从第 2 条起会直接复用池内通道**）：

#### 方式 1：用 `curl` 直接测试（最直观，支持 Gemini 原生与 OpenAI 两种格式）

```bash
# A. Gemini 原生格式
curl -sS http://127.0.0.1:8792/v1beta/models/gemini-embedding-2:embedContent \
  -H 'Content-Type: application/json' \
  -d '{"content":{"parts":[{"text":"你好，这是我的第一条向量请求"}]}}' | head -c 260
echo

# B. OpenAI 兼容格式（任何支持 OpenAI Embeddings 的客户端都能直接用）
curl -sS http://127.0.0.1:8792/v1/embeddings \
  -H 'Content-Type: application/json' \
  -d '{"model":"gemini-embedding-2","input":["文本一","文本二"]}' | head -c 260
echo
```

看到返回里包含 `"values":[0.0123, ...]`（共 **3072 维**浮点数），就代表整条链路已经完全跑通！

#### 方式 2：查看通道池里刚刚开出来的通道

```bash
curl -sS http://127.0.0.1:8792/__pool | python3 -m json.tool
```

你会看到 `total` 从 `0` 变成了 `1`（说明那 0.25 USDT 押金已经开出了可复用的通道），再查 `./bin/pay account list` 会发现 USDT 余额恰好少了 `0.25`。

#### 方式 3：接入你的业务代码（只需改 `base_url`）

- **OpenAI Python SDK**：

```python
from openai import OpenAI

client = OpenAI(
    api_key="any",  # 若配置文件里没设 api_key，填任意非空字符串即可
    base_url="http://127.0.0.1:8792/v1",
)
resp = client.embeddings.create(
    model="gemini-embedding-2",
    input=["第一段文本", "第二段文本"],
)
print(len(resp.data[0].embedding))  # 3072
```

- **Google `google-genai` SDK**：见下文 [2.5 只改 `base_url`](#25-只改-base_urlgemini-原生接口给paysh-配不明白的人)。

### 新手常见卡点速查（30 秒排错）

| 你看到的报错 / 现象              | 真实原因                                  | 怎么修                                                                                   |
| -------------------------------- | ----------------------------------------- | ---------------------------------------------------------------------------------------- |
| `402` / `押金不足` / `Custom: 1` | 钱包里 USDT 不足 `0.25`                   | 回到第 3 步确认转的是 **Solana 链 USDT** 且余额 ≥ 0.25；到账后等 60 秒自动恢复，无需重启 |
| `polkit` 相关报错                | Linux 无桌面环境缺授权策略文件            | 用 root 重跑一次 `bash scripts/install.sh` 或把钱包账户重建检查好权限                    |
| `Address already in use`         | 8792 端口已被别的程序占用                 | 换个端口启动：`./bin/paygem-rs serve --port 8793`                                        |
| `只支持 3072 维` (`400`)         | 业务代码里传了 `dimensions=768` 或 `1536` | 删除该参数或改为 `3072`（当前网关只允许 3072 维）                                        |
| 服务一重启又要等 2 秒？          | 正常现象或通道仍在磁盘恢复                | 通道凭证会自动持久化在 `var/` 目录，未过期的会在重启后自动载入                           |

---

## 0. 30 秒上手（老手速查）

**不需要写 paywall YAML，不需要懂 session 池，不需要读完全文。**

```bash
# 1) 装 pay CLI（只需一次）
bash scripts/install.sh

# 2) 起服务：一条命令搞定
#    首次启动自动生成带说明的 paygem.json，不用手写；
#    网关是远端时还会自动托管「USDT 过滤代理」——pay CLI 只认第一条 402 挑战（USDC），
#    只持 USDT 时会报 Custom:58，这个代理把挑战过滤成只剩 USDT。不需要另起进程。
python3 -m paygem.cli serve --port 8792

# 3) 把 SDK 的 base_url 指过来，其余代码一行不改 ↓
```

```python
from google import genai

client = genai.Client(
    api_key="any",                                    # 没设 PAYGEM_API_KEY 时随便填
    http_options={"base_url": "http://127.0.0.1:8792"},
)
r = client.models.embed_content(model="gemini-embedding-2", contents="hello")
print(len(r.embeddings[0].values))                    # 3072
```

**代理是自动的，但你仍然掌控它：**

```bash
python3 -m paygem.cli serve --no-auto-proxy   # 网关已是本地代理（systemd 托管）时用这个
curl -s http://127.0.0.1:8792/__pool          # 池状态人话版：现在该不该动手
```

**卡住了？** 一条命令逐项告诉你缺什么、怎么补：

```bash
python3 -m paygem.cli doctor
```

```
  [✓] pay 命令行：/opt/paygem/bin/pay → pay 0.30.0
  [✓] Solana 账户：● paygem [mainnet <你的Solana地址>]
  [✓] 押金预算：自由 1.02 USDT 只够 4 条（配置 4~8）；实际会停在 4 条，不会报错
  [✗] 监听端口：127.0.0.1:8792 被占用（Address already in use）
      → python3 -m paygem.cli serve --port 8793    # 或先停掉占用进程
  [✓] 上游网关：127.0.0.1:8897 可连通
  [✓] 配置文件：/opt/paygem/paygem.json 可解析
```

**运行时想看池子怎么样**（不用记数字，直接给结论）：

```bash
curl -s localhost:8792/__pool | python3 -c 'import json,sys;print(json.load(sys.stdin)["verdict"])'
# 健康：4 条（1 忙 / 3 闲），上限 8
# 扩容失败：押金不足；42s 后自动重试
```

> **为什么不需要 pay.sh 的 YAML**：`pay gate api` 要求 `name` / `subdomain` /
> `title` / `description` / `category` / `version` / `routing` / `endpoints[]`
> 八个必填块，再加 `metering.dimensions[].tiers[]`。paygem 直接驱动官方 `pay`
> 二进制打 402 网关，这些全都不需要 —— 详见
> [2.5 只改 `base_url`](#25-只改-base_urlgemini-原生接口给paysh-配不明白的人)。

---

## 1. 架构

```
                 ┌──────────────────────────────────────────────┐
 OpenAI 客户端 →  │  paygem serve  (paygem-rs / Python)          │
 (New API /      │   POST /v1/embeddings                        │
  业务服务 / SDK) │   GET  /healthz  /metrics  /v1/models        │
                 └───────────────┬──────────────────────────────┘
                                 │ EmbeddingClient
                    ┌────────────▼─────────────┐
                    │ 去重 + LRU 缓存 + 分批(≤100) │
                    └────────────┬─────────────┘
                                 │ ChannelPool（最少负载优先 / 熔断 / 限速）
        ┌────────────────┬───────┴────────┬────────────────┐
        ▼                ▼                ▼                ▼
   Channel A        Channel B        Channel C        Channel N
 (pay 账户 a)     (pay 账户 b)     (pay 账户 c)     (pay 账户 n)
  32 并发槽        32 并发槽        32 并发槽        32 并发槽
        └────────────────┴───────┬────────┴────────────────┘
                                 ▼
                    bin/pay (官方 CLI 0.30.0)
                    MPP 402 握手 / Solana 支付通道签名
                                 ▼
        https://generativelanguage.google.gateway-402.com
```

**为什么用官方 `pay` 二进制而不是自己实现签名**：MPP session 走 Solana 支付通道程序
`CHNLxYvVA28MJP9PrFuDXccuoGXAx7jBacfLEkahyGsX`，协议字段在 0.26 → 0.30 之间改过
（`deposit` → `depositAmount`）。自己实现等于重写整个支付栈，且会在协议升级时静默失效。
因此 paygem 只负责"高并发地驱动官方二进制"，把并发/限速/熔断/缓存/批处理做扎实。

---

## 2. 快速开始

```bash
cd /opt/paygem

# 1) 体检：网关单价 / 账户 / Solana 余额
python3 -m paygem.cli doctor

# 2) 启动 OpenAI 兼容服务
python3 -m paygem.cli serve --host 127.0.0.1 --port 8790

# 3) 调用（OpenAI 兼容）
curl -sS http://127.0.0.1:8790/v1/embeddings \
  -H 'Content-Type: application/json' \
  -d '{"model":"gemini-embedding-2","input":["NVDA 与 SOXL 的资金流耦合","BTC 与半导体同向性"]}'

# 4) 通道池状态
python3 -m paygem.cli channels
```

一次性嵌入（不启服务）：

```bash
echo -e "文本A\n文本B" | python3 -m paygem.cli embed --model gemini-embedding-2
```

---

## 2.5 只改 `base_url`：Gemini 原生接口（给「pay.sh 配不明白」的人）

pay.sh 的 `pay gate api` 需要一份 paywall YAML（`name` / `subdomain` / `title` /
`description` / `category` / `version` / `routing` / `endpoints[]` 八个必填块，
再加 `metering.dimensions[].tiers[]` 和可选的 `session:`）。
**paygem 不需要这些**：起服务就有一个与 Google 官方逐字一致的 Gemini 端点。

```bash
# 1) 起服务（零配置也能起；paygem.json 不存在就用默认值）
python3 -m paygem.cli serve --host 127.0.0.1 --port 8792

# 2) 把 SDK 的 base_url 指过来，其余代码一行不改
```

### Python（`google-genai`）

```python
from google import genai

client = genai.Client(
    api_key="任意非空字符串",              # 用 PAYGEM_API_KEY 时才校验
    http_options={"base_url": "http://127.0.0.1:8792"},
)

r = client.models.embed_content(
    model="gemini-embedding-2",
    contents="NVDA 与 SOXL 的资金流耦合",
    config={"task_type": "RETRIEVAL_DOCUMENT", "title": "研报"},
)
print(len(r.embeddings[0].values))        # 3072
```

### JavaScript（`@google/genai`）

```js
import { GoogleGenAI } from "@google/genai";

const ai = new GoogleGenAI({
  apiKey: "any",
  httpOptions: { baseUrl: "http://127.0.0.1:8792" },
});

const r = await ai.models.embedContent({
  model: "gemini-embedding-2",
  contents: [{ parts: [{ text: "hello" }] }],
  config: { taskType: "RETRIEVAL_QUERY" },
});
console.log(r.embeddings[0].values.length);
```

### curl（不用 SDK）

```bash
# 单条
curl -sS http://127.0.0.1:8792/v1beta/models/gemini-embedding-2:embedContent \
  -H 'Content-Type: application/json' \
  -d '{"content":{"parts":[{"text":"hello"}]},"taskType":"RETRIEVAL_QUERY"}'
# → {"embedding":{"values":[...3072 个数...]}}

# 批量（每个 request 可以带不同的 taskType / title，响应严格按原序返回）
curl -sS http://127.0.0.1:8792/v1beta/models/gemini-embedding-2:batchEmbedContents \
  -H 'Content-Type: application/json' \
  -d '{"requests":[
        {"content":{"parts":[{"text":"q1"}]},"taskType":"RETRIEVAL_QUERY"},
        {"content":{"parts":[{"text":"d1"}]},"taskType":"RETRIEVAL_DOCUMENT","title":"doc"}
      ]}'
# → {"embeddings":[{"values":[...]},{"values":[...]}]}

# 模型列表 / token 估算（不花钱）
curl -sS http://127.0.0.1:8792/v1beta/models
curl -sS http://127.0.0.1:8792/v1beta/models/gemini-embedding-2:countTokens \
  -H 'Content-Type: application/json' -d '{"contents":[{"parts":[{"text":"hello"}]}]}'
# → {"totalTokens":2}
```

### 支持的方法（与 Google v1beta Discovery 对齐）

| 方法                        | 路径                                             | 响应                                |
| --------------------------- | ------------------------------------------------ | ----------------------------------- |
| `models.embedContent`       | `POST /v1beta/models/{model}:embedContent`       | `{"embedding":{"values":[...]}}`    |
| `models.batchEmbedContents` | `POST /v1beta/models/{model}:batchEmbedContents` | `{"embeddings":[{"values":[...]}]}` |
| `models.countTokens`        | `POST /v1beta/models/{model}:countTokens`        | `{"totalTokens": n}`                |
| `models.list`               | `GET /v1beta/models`                             | `{"models":[...]}`                  |
| `models.get`                | `GET /v1beta/models/{model}`                     | `{"name":"models/...", ...}`        |

**发现文档**：`GET /openapi.json` 返回裁剪版 Gemini Discovery，`rootUrl` 按请求
`Host` 重写为本服务。这正是 pay.sh 官方 `pay gate api --openapi <Google Discovery JSON>`
做的事 —— 区别是 paygem 内置好了，你不用准备文件。

### 鉴权（三选一，等价）

```bash
-H "x-goog-api-key: $PAYGEM_API_KEY"     # Google SDK 默认
?key=$PAYGEM_API_KEY                     # Google curl 习惯（日志里自动脱敏）
-H "Authorization: Bearer $PAYGEM_API_KEY"  # OpenAI 习惯
```

未配置 `PAYGEM_API_KEY` 时不校验（本地自用）。

### 错误体（Google 原生）

```json
{
  "error": {
    "code": 400,
    "message": "只支持 3072 维，收到 768；...",
    "status": "INVALID_ARGUMENT"
  }
}
```

| 情况                    | HTTP | status                                                    |
| ----------------------- | ---- | --------------------------------------------------------- |
| 参数/维度/taskType 非法 | 400  | `INVALID_ARGUMENT`                                        |
| 鉴权失败                | 401  | `UNAUTHENTICATED`                                         |
| 模型不存在              | 404  | `NOT_FOUND`                                               |
| USDT 余额/押金不足      | 402  | `FAILED_PRECONDITION`（message 里带「充 0.25 USDT」人话） |
| session 池扩容中        | 503  | `UNAVAILABLE` + `Retry-After`                             |

> 为什么 402 不是 429：钱不够不是限流，重试无用。paygem 把
> `InstructionError: [0, {"Custom": 1}]` 这类链上错误统一翻译成
> 「押金不足」并给出下一步动作，而不是让用户对着 `Custom: 1` 猜。

### `taskType` / `title` 的语义正确性

`taskType` 会改变向量所处的语义空间（非对称检索里 query 与 document 的向量本就该
不同），`title` 只对 `RETRIEVAL_DOCUMENT` 生效但同样参与计算。
**两者都进缓存 key** —— 同一文本用不同 `taskType` 请求会各打一次上游，
绝不会命中同一条缓存返回语义错误的向量。

---

## 3. 通道配置（`paygem.json`）

```json
{
  "channels": [
    {
      "name": "paygem",
      "account": "paygem",
      "max_concurrency": 32,
      "rate_per_sec": 25.0,
      "weight": 1.0
    }
  ]
}
```

- `name`：通道名（日志/指标用）
- `account`：`pay account list` 里的 mainnet 账户名
- `max_concurrency`：**这条通道的并发上限**（核心参数）
- `rate_per_sec`：滑动 1 秒窗口速率上限
- `weight`：加权调度权重（越大越优先接单）

新增通道 = 新增一个 pay mainnet 账户（各自独立 MPP session），然后加一行配置。
总并发 = Σ `max_concurrency`。

---

## 3.5 关键坑：`MPP session open failed: Custom: 1` → `Custom: 58`

**症状**：钱包里明明有 USDT，`pay fetch` 却报
`MPP session open failed: Custom: 1`，开 `RUST_LOG=debug` 后在链上模拟里看到
`InstructionError: [0, {"Custom": 58}]`。

**根因（2026-11-27 源码级定位）**：

1. 网关 402 响应一次性下发 **5 条** `www-authenticate` 挑战，币种依次是
   **USDC / USDT / PYUSD / CASH / USDG**。
2. `pay` CLI 0.30.0 的挑战选择逻辑**固定取第一条**（USDC），完全不看钱包实际持有
   哪种币（`pay fetch --help` 也没有 `--currency` 选项）。
3. 于是它按 USDC 去构造 `payer_token_account`。若该 USDC ATA 不存在或余额不足，
   支付通道程序 `CHNLxYvVA28MJP9PrFuDXccuoGXAx7jBacfLEkahyGsX` 在
   `accounts/validation.rs` 里返回 `InvalidPayerTokenAccount = 58`。

**解法：USDT-only 挑战过滤代理（零链上成本、零私钥暴露）**

`scripts/usdt_challenge_proxy.py` 在本地起一个 HTTP 转发代理，把 402 响应里的
`www-authenticate` 列表裁成**只剩目标币种**，pay CLI 别无选择，只能按 USDT 开
session。`paygem.json` 的 `gateway` 指向该代理即可。

```bash
# 启动代理（systemd 已提供 deploy/paygem-usdt-proxy.service）
python3 scripts/usdt_challenge_proxy.py --port 8897 --mint usdt

# paygem.json
#   "gateway": "http://127.0.0.1:8897"
```

> 注意：代理只改写 402 的响应头，其余请求/响应原样透传；`resource_url` 不参与
> 签名校验（已实测 200 通过）。

**实测结果（2026-11-27 13:33 BJT）**：

```
POST http://127.0.0.1:8792/v1/embeddings  {"model":"gemini-embedding-2","input":[...]}
→ HTTP 200, 2 条 3072 维向量, 2.00s
→ 钱包 USDT 1.024168 → 0.774168（正好扣 0.25 USDT 押金，feePayer 代付 gas，SOL 不变）
```

**端口占用提醒**：本机默认端口使用 **8792**（避开常见的 8790/8791 本地服务端口），如需调整可通过 `--port` 或 `paygem.json` 修改。

---

## 3.6 session 池：配置驱动，不硬编码

网关对**单条** session 严格串行（并发打同一条回 402 `session_capacity_reserved`），
所以「上游并发 = 池里凭证条数」。池规模**不是常量**，由配置决定：

```json
{
  "session_pool": {
    "min": 4,
    "max": 8,
    "grow_backoff_s": 60.0,
    "grow_settle_s": 20.0,
    "grow_max_fails": 2
  }
}
```

| 字段             | 含义                                                           |
| ---------------- | -------------------------------------------------------------- |
| `min`            | 基线。池低于此值且全忙时**并发补齐**（冷启动/凭证集中过期）    |
| `max`            | 上限。已达基线后**单飞渐进**扩容（`inflight == 0` 才放行一条） |
| `grow_backoff_s` | 连续扩容失败后的退避时长                                       |
| `grow_settle_s`  | 扩容后的观察窗口（窗口到点池没长大 → 记一次失败）              |
| `grow_max_fails` | 连续失败多少次才退避（默认 2，避免一次网络抖动锁死 60s）       |

优先级：**CLI > 环境变量 > `paygem.json` > 内置默认（4/8）**

```bash
# 环境变量
PAYGEM_SESSION_POOL_MIN=6 PAYGEM_SESSION_POOL_MAX=16 python3 scripts/usdt_challenge_proxy.py

# CLI（最高优先级）
python3 scripts/usdt_challenge_proxy.py --session-pool-min 2 --session-pool-max 12

# 观测当前生效值与扩容状态机
curl -s http://127.0.0.1:8897/__pool | python3 -m json.tool
# → pool_min / pool_max / pool_ceil / pool_src / grow{inflight,blocked_until,watch,failures}
```

### 校验规则（钱的安全阀）

每条 session 押 **0.25 USDT**（可退），配置写错一个 0 就是几十 USDT 被锁。因此：

1. **非法值整层忽略 + 报警**，绝不"宽容修正"。
   `{min: 99, max: 1}` 这种笔误不会被修成 `99/99`（= 24.75 USDT 被锁），
   而是整层丢弃并沿用上一层合法值。
2. **`max` 是资金护栏，矛盾时永远优先满足 `max`**。
   只给 `--session-pool-max 1` 而当前 `min=4` → 结果 `1/1`（降 min，不抬 max）。
3. **安全上限 `SESSION_POOL_CEIL`（默认 64，可用 `PAYGEM_SESSION_POOL_CEIL` 调）**。
   `max=800` 会被钳到 64；`min` 超过上限则整层拒绝。
4. **扩容失败退避到期即清零失败计数**，否则 `fails >= grow_max_fails` 永久成立，
   池从此再也长不大（这是个真死锁，已修）。
5. **池空 + 退避中 → 立刻 503 `session_pool_exhausted` + `Retry-After`**。
   绝不无条件放行 —— 那会让每个请求都去撞一次注定失败的链上 open
   （~1.9s + `Custom:1`），把单点故障放大成雪崩。
6. **容量类错误不重试**。`transport.py` 把 `session_pool_exhausted` 归为
   `kind="capacity"`，`client.py` 直接上抛，`server.py` 映射成 503 + `Retry-After`。

### 关于「4」

`4` 只是**默认基线**，不是天花板也不是硬编码。压测口径是 `texts/s`：
单条 session ≈ 1.75 texts/s，N 条 ≈ N×1.75（实测 2→3.49、3→4.46、4→7.0 rps）。
但**攒批更快且免费**：3072 维 × 15 条/批 = 12~16 texts/s，不额外锁押金。
所以「加池」只在批已打满、且自由 USDT 充裕时才划算。

---

## 4. 资金：为什么只差 0.25 USDT

`paygem doctor` 会打印：

```
"pricing": { "gemini-embedding-2:embedContent": {"status":402, "price_usd_per_1m":[0.0]} },
"verdict": { "needs_session": true, "min_deposit_usdt": 0.25 }
```

即：单价 0，但需要先开 session。开 session 需要钱包里有 ≥0.25 USDT（Solana SPL）。

资金链路（`paygem fund`）：

```bash
# 体检两个 Gate 账户（uid / 余额 / 持仓 / 提现权限层级）
python3 -m paygem.cli gate-diag

# 提现权限探针（0.5U 低于最小额，不会出款）
python3 -m paygem.cli gate-probe --address <你的Solana地址>

# 预检（默认 dry-run，不提交）
python3 -m paygem.cli fund --amount 1.5 --address <你的Solana地址>

# 真正提交
python3 -m paygem.cli fund --amount 1.5 --address <你的Solana地址> --execute
```

Gate 实测费率：USDT 走 **SOL 链**，固定手续费 **0.5 USDT**，最小提现 **1 USDT**，0%。

### 使用 `GATE_ENV_FILE` / `GATE_KNOWN_ACCOUNTS` 的安全说明

- `paygem` 源码不保存任何真实 UID、资产余额或本地密钥路径。需要用脚本提现时，请通过环境变量注入自己的账户配置：
  - `GATE_ENV_FILE=/path/to/your_gate.env`（包含 `GATE_API_KEY` 与 `GATE_API_SECRET`）
  - `GATE_KNOWN_ACCOUNTS="main:/path/to/main.env,live:/path/to/live.env:live"`（可选多账户体检）
- 若在 Gate 遇到 `200 {code:70410500}`，表示 API Key 已有提现权限但被 Gate 安全策略拦截，请检查两项网页端设置：
  1. 该 API Key 的「允许提现」开关已开启且已过 **24h 冷却**；
  2. 目标 Solana 地址已加入提现白名单地址簿（新地址有 **24h 锁定**）。
- 若某账户在 `GATE_KNOWN_ACCOUNTS` 中带 `:live` 后缀且合约存在持仓，`gate-transfer` 默认拒绝从合约划走保证金，必须显式传入 `--allow-live-drain`。

---

## 5. 部署

```bash
sudo cp deploy/paygem.service /etc/systemd/system/
sudo cp deploy/paygem.env.example /etc/paygem.env   # 按需改
sudo systemctl daemon-reload
sudo systemctl enable --now paygem
systemctl status paygem --no-pager
```

---

## 5.5 性能：首响应优化与极限并发（2026-11-27 实测）

### 分层基线（优化前）

| 层                         | 耗时       | 说明                                                                          |
| -------------------------- | ---------- | ----------------------------------------------------------------------------- |
| 代理 → 网关 402 往返       | 160 ms     | 每次请求重建 TLS（`urllib.request.urlopen` + `ssl.create_default_context()`） |
| pay CLI 纯启动（本地 200） | 70–140 ms  | 81MB 二进制 + 账户后端加载                                                    |
| pay CLI 打真实网关         | **765 ms** | 402 → 查 session → 签名 → 200（含 3072 维向量）                               |
| paygem 冷请求              | 1878 ms    | 含首次开 session                                                              |
| paygem 缓存命中            | 2 ms       | LRU                                                                           |
| paygem 热请求（新文本）    | 769 ms     | ≈ pay CLI 本身，说明 paygem 层几乎零开销                                      |

结论：**paygem 自身不是瓶颈，瓶颈是「每次请求 spawn 一个 pay 子进程」+「代理层每请求重建 TLS」。**

### 已落地的 5 项优化

1. **代理层 keep-alive 连接池**（`scripts/usdt_challenge_proxy.py`）

   - 全局 `SSLContext` 单例（省 ~10ms/请求）
   - 按 `(host, port)` 复用 `http.client.HTTPSConnection`（省 ~30ms/请求）
   - 连接失效自动重连重试一次
   - 402 稳态：**160ms → 128ms（-20%）**

2. **`TCP_NODELAY`**（代理 + paygem direct 连接池 + mock 网关）

   - 连接复用后小请求会撞上 40ms delayed ACK（实测 1 并发 p50 5ms → 48ms）
   - 开启后回到 6ms

3. **`listen` backlog 修复**（`paygem/server.py`，**最关键的一项**）

   - 坑：`TCPServer.__init__` 内部就调 `socket.listen(self.request_queue_size)`。
     在实例化之后再赋 `srv.request_queue_size = 512` **完全无效**，listen 早已用默认值 **5** 完成。
   - 后果：16 并发起 accept 队列溢出 → SYN 被丢 → 1s 重传 → p95 直接 1036ms。
   - 修法：用**类属性**声明 `request_queue_size = 512`（`_ThreadingHTTPServer`）。

4. **并发闸门**（`max_inflight`，默认 128）

   - 超限直接 503 `overloaded`，避免 `ThreadingHTTPServer` 无限开线程把机器打挂。
   - 用 `BoundedSemaphore(blocking=False)`，不排队、不拖尾。

5. **请求级去重 + RPC 注入**
   - 相同 `(model, dim, text)` 的并发请求只打一次上游，其余挂在 `_Inflight.event` 上等结果。
   - `rpc_url` 注入 `PAY_RPC_URL` / `PAY_MAINNET_RPC_URL`：pay CLI 每次 fetch 都查 session 状态，
     默认节点可能是 119ms 的 publicnode，换 `api.mainnet-beta.solana.com`（38ms）直接省上百毫秒。

### 压测结果（mock 网关隔离支付链路，3072 维）

复现命令：

```bash
python3 scripts/mock_gateway.py --port 8895 --dim 3072 &
PAYGEM_DIRECT=1 python3 -m paygem.cli --config /tmp/paygem-bench.json serve &
python3 scripts/bench.py --url http://127.0.0.1:8793/v1/embeddings \
    --stages 1,4,8,16,32,64,128,256 --total 100 --mode unique
```

**unique 模式（每条文本不同，打满上游）**

| 并发    | 修复前 rps          | 修复后 rps | 修复前 p95    | 修复后 p95   | 失败率 |
| ------- | ------------------- | ---------- | ------------- | ------------ | ------ |
| 1       | 159.8               | 158.6      | 8.6 ms        | 7.8 ms       | 0      |
| 8       | 261.6               | 237.7      | 40.0 ms       | 66.6 ms      | 0      |
| 16      | 255.2               | 283.1      | 71.9 ms       | 99.0 ms      | 0      |
| **32**  | **94.9**            | **245.8**  | **1024.8 ms** | **365.1 ms** | 0      |
| **64**  | **78.2**（10 失败） | **268.6**  | **1083.1 ms** | **308.2 ms** | **0**  |
| 128     | —                   | 269.9      | —             | 318.0 ms     | 0      |
| **256** | —                   | **256.1**  | —             | **322.4 ms** | **0**  |

**same 模式（缓存 + 去重路径）**

| 并发 | 修复前 rps | 修复后 rps | 失败率（前 → 后） |
| ---- | ---------- | ---------- | ----------------- |
| 1    | 539.6      | 578.6      | 0 → 0             |
| 8    | 182.2      | 610.5      | 0 → 0             |
| 32   | 139.0      | 546.9      | 1.5% → **0**      |
| 64   | 154.3      | 619.6      | 11.5% → **0**     |
| 128  | 87.9       | 541.8      | **36% → 0**       |
| 256  | —          | 516.7      | **0**             |

**关键结论**

- 32 并发 rps **+159%**，64 并发 **+244%**，128 并发缓存路径 **+516%**。
- 修复前 64 并发就有连接重置；修复后 **256 并发零失败**。
- 修复后 unique 模式吞吐稳定在 **256–283 rps**，已等于 mock 上游自身上限（295 rps）——
  说明 **paygem 不再是瓶颈**，真实上限由 pay CLI 子进程与上游决定。

### 真实链路实测（2026-11-27 第二轮）

#### 1. 修掉一个把整条链路打死的 bug

`scripts/usdt_challenge_proxy.py` 里 `Handler.setup()` 和 `_upstream_request()` 都在设
`TCP_NODELAY`，但**文件顶部漏了 `import socket`**。后果不是"少了个优化"，而是：

- `setup()` 抛 `NameError` → `socketserver` 直接断开连接，不返回任何响应；
- 表现成 paygem 一律 **502 `error sending request for url (127.0.0.1:8897/...)`**，
  极易误判成"网关挂了 / 押金没了"。

补上 `import socket` 后，同一个请求立刻恢复 200。**教训：`compileall` 抓不到
`NameError`，改完这类脚本必须真跑一次请求。**

#### 2. 真实网关 402 路径压测（零成本，不消耗押金）

`bench.py` 直接打代理的 402 路径（`/v1beta/models/gemini-embedding-2:embedContent`），
测的是**真实 TLS 往返 + keep-alive 连接池**，全程不涉及支付：

| 并发 | rps       | p50      | p95      | 失败  | 代理 RSS |
| ---- | --------- | -------- | -------- | ----- | -------- |
| 1    | 7.7       | 128.5 ms | 132.1 ms | 0     | 24 MB    |
| 8    | 55.5      | 139.1 ms | 154.0 ms | 0     | 26 MB    |
| 32   | 181.8     | 141.4 ms | 163.5 ms | 0     | 30 MB    |
| 64   | 274.2     | 160.3 ms | 189.5 ms | 0     | 34 MB    |
| 128  | **372.7** | 176.1 ms | 199.4 ms | **0** | 35 MB    |

结论：keep-alive 池在**真实 TLS**下也成立 —— 128 并发 p50 只从 128ms 涨到 176ms，
吞吐线性到 373 rps，无连接风暴、无重置。旧实现每请求重建 TLS 会在这条基线上再叠加
~160ms。

#### 3. 资金类失败：30s → 12ms（第二关键的修复）

无资金时（`Custom:1` = 押金/余额不足）的真实表现曾经是**每个请求 30 秒**：

```
req1 code=502 wall=30011ms
req2 code=502 wall=5667ms
req3 code=502 wall=30013ms     ← body: 通道池全部冷却/满载，30s 内无可用通道
```

根因是**把"钱不够"当成了"通道不健康"**：`Channel.release(ok=False)` 累加
`consecutive_failures`，3 次后进入 5s→10s→20s→40s 指数冷却；等冷却超过 30s，
`pool.acquire(timeout=30.0)` 就只能干等到超时。128 并发下等于全站停摆。

修法（三处联动）：

- `transport.py`：`PayTransportError` 新增 `kind` 字段，用 `_classify()` 把
  `failed simulation` / `Session open failed` / `Custom:1` / `Custom:58` 归为
  `kind="payment"`（确定性失败，不重试）。
- `channels.py`：`release(..., payment_fault=True)` **不计入指数冷却**，只置
  `PAYMENT_BLOCK_S = 5s` 的快速失败窗口；新增 `pool.payment_blocked()`。
- `client.py`：拿通道前先查 `payment_blocked()`，命中直接抛 `kind="payment"`，
  **一个 pay 子进程都不 spawn**；`server.py` 把这类错误映射成 **402 +
  `Retry-After: 5`**（而不是 502）。

修复后同一场景：

| 并发           | rps        | p50       | p95     | 状态码 | 备注                             |
| -------------- | ---------- | --------- | ------- | ------ | -------------------------------- |
| 1（首次）      | —          | 831 ms    | —       | 402    | 真打一次 pay CLI，判定为资金问题 |
| 1（5s 窗口内） | —          | **12 ms** | —       | 402    | 直接快速失败                     |
| 8              | 1297.7     | 5.0 ms    | 7.3 ms  | 402×64 | 窗口内                           |
| 32             | 1358.0     | 12.7 ms   | 19.3 ms | 402×64 | 窗口内                           |
| 64             | **1185.2** | 10.8 ms   | 23.6 ms | 402×64 | 窗口内，RSS 24MB                 |

`/healthz` 里能看到 `payment_blocked_s_left` 与 `consecutive_failures: 0`
（通道保持 healthy），钱到账后 5s 内自动恢复，**不需要重启**。

#### 4. 真实 200 冷请求

补上 `import socket` 后，一次真实 `POST /v1/embeddings`（新文本、需开 MPP session）
返回 **200 / 1.78s / 3072 维**。这 1.78s ≈ pay CLI 765ms × 2（402 探测 + 开 session 后重放）

- 链上确认，属于 CLI 架构成本。

#### 5. systemd 托管（重启不再丢服务）

```bash
cp deploy/paygem-rs.service /etc/systemd/system/
cp deploy/paygem.env.example /etc/paygem.env
systemctl daemon-reload
systemctl enable --now paygem-rs
```

提示：`/etc/paygem.env` 里按需设置 `PAYGEM_PORT`（或留空使用 `paygem.json` 里的 `8792`），对外监听时务必设置 `PAYGEM_API_KEY`。

### 当前真实链路的剩余瓶颈（无法靠代码消除）

`pay fetch` 每次都要 spawn 一个 81MB 的 Rust 二进制，并做一次链上 session 状态查询。
这是官方 CLI 的架构约束（无 daemon 模式；`pay mcp` 需要交互式批准，不适合无人值守）。
要再降一个数量级只能自研 MPP 客户端，代价是协议升级时静默失效的风险。

---

## 6. 测试

```bash
cd /opt/paygem
cargo test --workspace           # Rust 核心与并发单测
python3 -m pytest tests -q       # Python 控制面与协议测试
```

覆盖：协议层请求/响应（含错误与维度不一致）、通道并发上限/滑动限速/熔断退避、
通道池最少负载调度、OpenAI/Gemini 兼容服务端（单条/批量/顺序/缓存命中/鉴权/健康/指标）、
并发闸门与优雅停机、TTL 抖动防惊群与字节预算 LRU 缓存。

---

## 7. 目录（Monorepo）

```
/opt/paygem
├── Cargo.toml                 # Cargo Workspace 根（paygem-core + paygem-server）
├── crates/
│   ├── paygem-core/           # 纯 Rust 核心：可配置超时/TTL/抖动/保活、单飞聚合器、f32 LRU、USDT 402 Session 池
│   └── paygem-server/         # 原生二进制 paygem-rs（tokio + axum + reqwest + SIGHUP + TaskLifecycle）
├── bin/
│   ├── pay                    # 官方 pay CLI 0.30.0（vendored）
│   └── paygem-rs              # `cargo build --release -p paygem-server` 产出（gitignored，本地自编译）
├── paygem/
│   ├── config.py              # 配置装载
│   ├── channels.py            # 通道 + 通道池（并发/限速/熔断）
│   ├── gemini.py              # 协议层纯函数（请求构造/响应解析）
│   ├── transport.py           # 驱动 pay 二进制（或 direct 模式）
│   ├── client.py              # 批处理 + 去重缓存 + 故障转移
│   ├── server.py              # Python 控制面后备 HTTP 服务
│   ├── usdt_proxy.py          # Python USDT 过滤代理后备
│   ├── doctor.py              # 六项体检与可复制修复命令
│   ├── gate_fund.py           # Gate → Solana 提现
│   └── cli.py                 # serve（自动优选 paygem-rs）/ embed / doctor / channels / fund
├── tests/                     # Python 单测与契约测试
├── deploy/                    # paygem-rs.service / paygem.service / env 样例
├── scripts/
│   ├── install.sh             # 一键装 pay + 自编译 paygem-rs + 跑全测
│   ├── mock_gateway.py        # mock Gemini 网关（压测隔离支付链路）
│   └── bench.py               # 阶梯并发压测
├── paygem.example.json        # 全量可配置参考模板（所有时长均无硬编码）
└── paygem.json                # 本机运行时配置（gitignored）
```

### 从源码自己编译 `paygem-rs`

```bash
cd /opt/paygem
cargo build --release -p paygem-server -j 2
install -m 0755 target/release/paygem-rs bin/paygem-rs
./bin/paygem-rs --help
./bin/paygem-rs serve --port 8792
```

所有时长参数均可在 `paygem.json`、`PAYGEM_*` 环境变量或 CLI 参数调整（无硬编码）：

- `session_pool.ttl_s`（默认 `280.0`，设 `0` 表示永不主动过期仅靠 402 自愈）
- `session_pool.ttl_jitter_s`（默认 `25.0`，错峰随机抖动防冷清后惊群重开）
- `session_pool.keepalive_interval_s`（默认 `0.0` 禁用，设 `> 0` 按需后台轻量保活核心 session）
- `session_pool.max_concurrent_open` / `acquire_timeout_s` / `grow_backoff_s` / `grow_settle_s` / `payment_block_s`
- `cache_max_mb`（紧凑 `f32` LRU 字节预算，默认 `16.0` MB）、`upstream_timeout_s`、`upstream_pool_idle_timeout_s`
- 运行时修改 `paygem.json` 后 `kill -HUP <pid>` 即刻热重载（不丢弃在飞 session）。
