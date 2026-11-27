"""session 池并发压测（直打 8897 代理，绕开 paygem 聚合器）。

目的：验证
  1. 单 session 并发 = 1（网关硬限）
  2. 代理侧按凭证加锁后，高并发不再出现 session_capacity_reserved（变成排队）
  3. 池里有 N 条凭证时，吞吐 ≈ N × 单条吞吐

用法：python3 /tmp/bench_pool.py [conc1,conc2,...]
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request

PROXY = "http://127.0.0.1:8897"
PATH = "/v1beta/models/gemini-embedding-2:batchEmbedContents"


def body(i: int) -> bytes:
    return json.dumps(
        {
            "requests": [
                {
                    "model": "models/gemini-embedding-2",
                    "content": {"parts": [{"text": f"bench-{i}-{time.time()}"}]},
                }
            ]
        },
        separators=(",", ":"),
    ).encode()


def one(i: int) -> tuple[int, float, str]:
    t0 = time.perf_counter()
    req = urllib.request.Request(
        PROXY + PATH, data=body(i), headers={"content-type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=180) as f:
            raw = f.read()
        dt = (time.perf_counter() - t0) * 1000
        return 200, dt, f"{len(raw)}B"
    except urllib.error.HTTPError as e:
        dt = (time.perf_counter() - t0) * 1000
        return e.code, dt, e.read()[:180].decode("utf-8", "replace").replace("\n", " ")
    except Exception as e:  # noqa: BLE001
        return -1, (time.perf_counter() - t0) * 1000, str(e)[:180]


def pct(v: list[float], p: float) -> float:
    if not v:
        return 0.0
    v = sorted(v)
    k = (len(v) - 1) * p / 100
    f = int(k)
    c = min(f + 1, len(v) - 1)
    return v[f] + (v[c] - v[f]) * (k - f)


def run(conc: int, total: int) -> None:
    import threading

    results: list[tuple[int, float, str]] = []
    lock = threading.Lock()
    idx = {"n": 0}

    def worker() -> None:
        while True:
            with lock:
                i = idx["n"]
                if i >= total:
                    return
                idx["n"] = i + 1
            r = one(i)
            with lock:
                results.append(r)

    t0 = time.perf_counter()
    ts = [threading.Thread(target=worker) for _ in range(conc)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    wall = time.perf_counter() - t0

    ok = [d for c, d, _ in results if c == 200]
    bad = [(c, m) for c, d, m in results if c != 200]
    errs: dict[str, int] = {}
    for c, m in bad:
        k = f"{c}:{m[:80]}"
        errs[k] = errs.get(k, 0) + 1

    print(
        f"conc={conc:<3} total={total:<4} ok={len(ok):<4} fail={len(bad):<3} "
        f"rps={total / wall:6.2f} "
        f"p50={pct(ok, 50):7.0f} p95={pct(ok, 95):7.0f} p99={pct(ok, 99):7.0f}ms"
    )
    for k, n in errs.items():
        print(f"        ! {n}x {k}")


if __name__ == "__main__":
    ladder = [1, 2, 4, 8, 16]
    if len(sys.argv) > 1:
        ladder = [int(x) for x in sys.argv[1].split(",")]

    code, dt, msg = one(-1)
    print(f"预热: {code} {dt:.0f}ms {msg[:120]}")
    if code != 200:
        print("预热失败")
        sys.exit(1)
    print()
    for c in ladder:
        run(c, max(c * 4, 8))
        time.sleep(0.5)
