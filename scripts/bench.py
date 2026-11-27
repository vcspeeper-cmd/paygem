#!/usr/bin/env python3
"""paygem 阶梯并发压测。

用法
----
    # 对 mock 网关实例（PAYGEM_DIRECT=1，服务端在 8793）压测
    python3 scripts/bench.py --url http://127.0.0.1:8793/v1/embeddings \
        --stages 1,4,8,16,32,64 --total 200 --mode unique

    # 测缓存/去重路径（所有请求同一文本）
    python3 scripts/bench.py --url ... --stages 1,8,32 --total 200 --mode same

    # 观察服务端进程资源
    python3 scripts/bench.py --url ... --pid <paygem_pid>

输出：每档并发的 吞吐/均值/P50/P95/P99/max/状态码分布/失败率 + 服务端 RSS/线程数。
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request


def _pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def _proc_stats(pid: int | None) -> str:
    if not pid:
        return ""
    try:
        with open(f"/proc/{pid}/status") as f:
            st = dict(
                line.split(":", 1) for line in f if ":" in line
            )
        rss = int(st.get("VmRSS", "0 kB").split()[0]) // 1024
        thr = st.get("Threads", "?").strip()
        return f"rss={rss}MB thr={thr}"
    except Exception:
        return "proc=? "


def _one(url: str, text: str, timeout: float) -> tuple[float, int, str]:
    body = json.dumps({"model": "gemini-embedding-2", "input": [text]}).encode()
    req = urllib.request.Request(
        url, data=body, headers={"content-type": "application/json"}, method="POST"
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            r.read()
            return time.perf_counter() - t0, r.status, ""
    except urllib.error.HTTPError as e:
        try:
            msg = e.read()[:160].decode("utf-8", "replace")
        except Exception:
            msg = ""
        return time.perf_counter() - t0, e.code, msg
    except Exception as e:  # noqa: BLE001
        return time.perf_counter() - t0, 0, str(e)[:160]


def run_stage(
    url: str, concurrency: int, total: int, mode: str, tag: str, timeout: float, pid: int | None
) -> dict:
    lat: list[float] = []
    codes: dict[int, int] = {}
    errs: list[str] = []
    lock = threading.Lock()
    idx = [0]

    def worker() -> None:
        while True:
            with lock:
                i = idx[0]
                idx[0] += 1
            if i >= total:
                return
            text = f"{tag}-fixed" if mode == "same" else f"{tag}-{i}"
            dt, code, err = _one(url, text, timeout)
            with lock:
                lat.append(dt)
                codes[code] = codes.get(code, 0) + 1
                if err:
                    errs.append(err)

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(concurrency)]
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.perf_counter() - t0

    lat.sort()
    ok = codes.get(200, 0)
    res = {
        "concurrency": concurrency,
        "total": total,
        "wall_s": round(wall, 3),
        "rps": round(total / wall, 1) if wall > 0 else 0.0,
        "ok": ok,
        "fail_rate": round(1 - ok / total, 4) if total else 0.0,
        "mean_ms": round(statistics.fmean(lat) * 1000, 1) if lat else 0.0,
        "p50_ms": round(_pct(lat, 0.50) * 1000, 1),
        "p95_ms": round(_pct(lat, 0.95) * 1000, 1),
        "p99_ms": round(_pct(lat, 0.99) * 1000, 1),
        "max_ms": round(lat[-1] * 1000, 1) if lat else 0.0,
        "codes": codes,
        "proc": _proc_stats(pid),
        "sample_err": errs[0][:120] if errs else "",
    }
    return res


def main() -> int:
    p = argparse.ArgumentParser(description="paygem 阶梯并发压测")
    p.add_argument("--url", default="http://127.0.0.1:8792/v1/embeddings")
    p.add_argument("--stages", default="1,4,8,16,32,64")
    p.add_argument("--total", type=int, default=200, help="每档总请求数")
    p.add_argument("--mode", choices=["unique", "same"], default="unique")
    p.add_argument("--timeout", type=float, default=300.0)
    p.add_argument("--pid", type=int, default=0, help="paygem 进程 pid（观察 RSS/线程）")
    p.add_argument("--json-out", default="")
    args = p.parse_args()

    stages = [int(x) for x in args.stages.split(",") if x.strip()]
    pid = args.pid or None

    # 预热（触发连接建立/缓存初始化，不计入统计）
    _one(args.url, "warmup", args.timeout)

    rows = []
    print(f"# url={args.url} mode={args.mode} total/stage={args.total}")
    hdr = (
        f"{'conc':>5} {'rps':>8} {'mean':>8} {'p50':>8} {'p95':>8} {'p99':>8} "
        f"{'max':>8} {'fail':>6}  codes / proc"
    )
    print(hdr)
    print("-" * len(hdr))
    for c in stages:
        r = run_stage(args.url, c, args.total, args.mode, f"s{c}", args.timeout, pid)
        rows.append(r)
        print(
            f"{r['concurrency']:>5} {r['rps']:>8} {r['mean_ms']:>8} {r['p50_ms']:>8} "
            f"{r['p95_ms']:>8} {r['p99_ms']:>8} {r['max_ms']:>8} {r['fail_rate']:>6}  "
            f"{r['codes']} {r['proc']}"
        )
        if r["sample_err"]:
            print(f"      sample_err: {r['sample_err'][:110]}")

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump({"url": args.url, "mode": args.mode, "rows": rows}, f, ensure_ascii=False, indent=1)
        print(f"\njson -> {args.json_out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
