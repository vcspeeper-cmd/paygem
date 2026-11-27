#!/usr/bin/env python3
"""等网关结算旧通道 → 用 4 并发真打生产，验证「配置驱动池」饱和扩容。

流程：
  1. 轮询 pay account list，等自由 USDT >= 0.25（网关 settle 旧通道后释放押金）
  2. 清空本地 session-cache（旧凭证已 TTL 过期，避免脏数据）
  3. 4 并发单条文本打 8792（聚合器已关，直通 8897）→ 池应按 min=4 快速补齐
  4. 打印 /__pool 与延迟分布

只读余额 + 免费 embedding 调用；押金 0.25U/条可退，网关自行结算。
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

PAY = "/opt/paygem/bin/pay"
PROXY = "http://127.0.0.1:8897/__pool"
API = "http://127.0.0.1:8792/v1/embeddings"
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def balances() -> tuple[float, float]:
    # pay CLI 的表格走 stderr，必须合并捕获
    out = subprocess.run(
        [PAY, "account", "list"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    ).stdout
    out = ANSI.sub("", out)
    free = in_chan = 0.0
    block = out.split("paygem")
    seg = block[1].split("recon")[0] if len(block) > 1 else ""
    for line in seg.splitlines():
        m = re.search(r"USDT\s+([\d.]+)\s+available in channels", line)
        if m:
            in_chan = float(m.group(1))
            continue
        m = re.search(r"USDT\s+([\d.]+)", line)
        if m:
            free = float(m.group(1))
    return free, in_chan


def pool() -> dict:
    try:
        with urllib.request.urlopen(PROXY, timeout=5) as r:
            return json.load(r)
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:120]}


def embed(i: int) -> tuple[int, float, str]:
    body = json.dumps(
        {"model": "gemini-embedding-2", "input": [f"池化饱和测试 #{i}"]}
    ).encode()
    req = urllib.request.Request(API, data=body, headers={"content-type": "application/json"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            data = json.load(r)
            dims = len(data["data"][0]["embedding"]) if "data" in data else 0
            return r.status, time.time() - t0, f"dims={dims}"
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        return exc.code, time.time() - t0, raw[:180]
    except Exception as exc:  # noqa: BLE001
        return 0, time.time() - t0, str(exc)[:180]


def main() -> int:
    log("等待网关结算旧通道（自由 USDT >= 0.25）…")
    deadline = time.time() + 900
    while time.time() < deadline:
        free, in_chan = balances()
        log(f"free={free:.4f} in_channels={in_chan:.4f}")
        if free >= 0.25:
            break
        time.sleep(20)
    else:
        log("超时：自由 USDT 仍不足 0.25，放弃压测（不改动任何资金）")
        return 2

    log(f"清空本地凭证缓存（旧凭证已过期）")
    subprocess.run(["rm", "-f", "/var/lib/paygem/session-cache.json"], check=False)

    log("池状态（压测前）: " + json.dumps(pool().get("keys", {}), ensure_ascii=False))
    log("4 并发单条文本 → 8792（聚合器已关，直通 8897）")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=4) as ex:
        results = list(ex.map(embed, range(4)))
    wall = time.time() - t0
    ok = sum(1 for c, _, _ in results if c == 200)
    for i, (code, dt, extra) in enumerate(results):
        log(f"  #{i} -> {code} {dt * 1000:.0f}ms {extra}")
    lat = sorted(dt for _, dt, _ in results)
    log(f"汇总 ok={ok}/4 wall={wall:.2f}s p50={lat[len(lat)//2] * 1000:.0f}ms")

    p = pool()
    log("池状态（压测后）: " + json.dumps(
        {"min": p.get("pool_min"), "max": p.get("pool_max"),
         "keys": p.get("keys"), "grow": p.get("grow"), "stats": p.get("stats")},
        ensure_ascii=False))
    free, in_chan = balances()
    log(f"资金：free={free:.4f} in_channels={in_chan:.4f}（押金可退，网关自行结算）")
    return 0 if ok == 4 else 1


if __name__ == "__main__":
    sys.exit(main())
