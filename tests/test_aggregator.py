"""批聚合器测试：确定性 / 单飞 / 双阈值 / RAII / 背压。

核心验收标准（对应 vcptoolbox ``memo_geometry.rs`` 的
"thread-count-independent bits"）：
    **并发 N 与串行 1 的输出逐字节相同。**
"""

from __future__ import annotations

import hashlib
import threading
import time

import pytest

from paygem.aggregator import BatchAggregator


def _vec(text: str, dim: int = 8) -> list[float]:
    """由文本确定性派生的假向量（模拟 embedding 的"同文本同向量"语义）。"""
    h = hashlib.blake2b(text.encode("utf-8"), digest_size=dim * 4).digest()
    return [float(int.from_bytes(h[i * 4 : i * 4 + 4], "big")) / 2**32 for i in range(dim)]


def _key(model: str, dim, text: str, task_type=None, title=None) -> str:
    h = hashlib.blake2b(text.encode("utf-8"), digest_size=16).hexdigest()
    return f"{model}|{dim or 0}|{task_type or ''}|{title or ''}|{h}"


class _Recorder:
    """记录每次 dispatch 的批量大小，用于验证聚合真的发生了。"""

    def __init__(self, delay_s: float = 0.0) -> None:
        self.calls: list[int] = []
        self.delay_s = delay_s
        self._lock = threading.Lock()

    def __call__(self, texts, model, dim, task_type, title=None):
        if self.delay_s:
            time.sleep(self.delay_s)
        with self._lock:
            self.calls.append(len(texts))
        return [_vec(t) for t in texts], "fake"


def _make(rec, **kw):
    defaults = dict(linger_ms=20.0, max_batch=100, workers=4, queue_depth=64, timeout_s=10.0)
    defaults.update(kw)
    return BatchAggregator(rec, _key, **defaults)


# ----------------------------------------------------------------------
def test_single_submit_returns_aligned_vectors():
    rec = _Recorder()
    agg = _make(rec)
    try:
        texts = ["alpha", "beta", "gamma"]
        out = agg.submit(texts, "m", None, None)
        assert len(out) == 3
        for t, v in zip(texts, out):
            assert v == _vec(t)
    finally:
        agg.close()


def test_duplicate_texts_in_one_submit_are_single_flighted():
    rec = _Recorder()
    agg = _make(rec)
    try:
        out = agg.submit(["x", "x", "x", "y"], "m", None, None)
        assert len(out) == 4
        assert out[0] == out[1] == out[2] == _vec("x")
        assert out[3] == _vec("y")
        # 上游只应看到 2 条唯一文本
        assert sum(rec.calls) == 2
    finally:
        agg.close()


def test_cross_request_batching_merges_concurrent_submits():
    """100 个并发请求各 1 条文本 → 上游 batch 数应远小于 100。"""
    rec = _Recorder(delay_s=0.05)  # 让批有机会攒起来
    agg = _make(rec, linger_ms=30.0, max_batch=100, workers=4)
    try:
        results: dict[str, list[float]] = {}
        errors: list[BaseException] = []
        lock = threading.Lock()

        def one(i: int) -> None:
            try:
                v = agg.submit([f"text-{i}"], "m", None, None)[0]
                with lock:
                    results[f"text-{i}"] = v
            except BaseException as exc:  # noqa: BLE001
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=one, args=(i,)) for i in range(100)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)

        assert not errors, errors[:3]
        assert len(results) == 100
        # 关键断言：100 个请求被压成远少于 100 个上游 batch
        assert len(rec.calls) < 100
        assert max(rec.calls) > 1
    finally:
        agg.close()


def test_determinism_concurrent_equals_serial():
    """并发 N 与串行 1 的输出逐字节相同 —— 并发改造的验收标准。"""
    texts = [f"det-{i}" for i in range(60)]

    # 串行：一次一条
    rec_s = _Recorder()
    agg_s = _make(rec_s, linger_ms=1.0, max_batch=100, workers=1)
    try:
        serial = {t: agg_s.submit([t], "m", None, None)[0] for t in texts}
    finally:
        agg_s.close()

    # 并发：60 线程各一条
    rec_c = _Recorder(delay_s=0.01)
    agg_c = _make(rec_c, linger_ms=20.0, max_batch=100, workers=8)
    try:
        conc: dict[str, list[float]] = {}
        lock = threading.Lock()

        def one(t: str) -> None:
            v = agg_c.submit([t], "m", None, None)[0]
            with lock:
                conc[t] = v

        threads = [threading.Thread(target=one, args=(t,)) for t in texts]
        for th in threads:
            th.start()
        for th in threads:
            th.join(20)
    finally:
        agg_c.close()

    assert set(serial) == set(conc)
    for t in texts:
        assert serial[t] == conc[t], f"文本 {t} 并发与串行结果不同"


def test_dispatch_error_propagates_to_all_slots():
    """dispatch 抛异常 → 同批所有等待者都收到异常，不能有线程永久挂住。"""

    def boom(texts, model, dim, task_type, title=None):
        raise RuntimeError("upstream exploded")

    agg = _make(boom, linger_ms=10.0, workers=2, timeout_s=5.0)
    try:
        errs: list[BaseException] = []
        lock = threading.Lock()

        def one(i: int) -> None:
            try:
                agg.submit([f"e{i}"], "m", None, None)
            except BaseException as exc:  # noqa: BLE001
                with lock:
                    errs.append(exc)

        threads = [threading.Thread(target=one, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)

        assert len(errs) == 10
        assert all(isinstance(e, RuntimeError) for e in errs)
    finally:
        agg.close()


def test_linger_flushes_partial_batch():
    """只来 1 条也要在 linger 窗口后 flush，不能无限等待凑批。"""
    rec = _Recorder()
    agg = _make(rec, linger_ms=30.0, max_batch=100, workers=2)
    try:
        t0 = time.perf_counter()
        out = agg.submit(["solo"], "m", None, None)
        elapsed = time.perf_counter() - t0
        assert out[0] == _vec("solo")
        # 必须在 linger 附近返回，而不是等到 max_batch 凑满
        assert elapsed < 1.0
    finally:
        agg.close()


def test_capacity_trigger_flushes_without_waiting_linger():
    """凑满 max_batch 立刻 flush，不等 linger 到期。"""
    rec = _Recorder()
    agg = _make(rec, linger_ms=5000.0, max_batch=10, workers=2)
    try:
        t0 = time.perf_counter()
        out = agg.submit([f"c{i}" for i in range(10)], "m", None, None)
        elapsed = time.perf_counter() - t0
        assert len(out) == 10
        assert rec.calls == [10]
        # 容量触发必须远快于 5s 的 linger
        assert elapsed < 1.0
    finally:
        agg.close()


def test_different_models_do_not_merge():
    """不同 model 的请求不能合进同一个上游 batch。"""
    rec = _Recorder()
    agg = _make(rec, linger_ms=10.0, max_batch=100, workers=2)
    try:
        agg.submit(["same"], "model-a", None, None)
        agg.submit(["same"], "model-b", None, None)
        # 两个 model 各一个 batch
        assert len(rec.calls) == 2
    finally:
        agg.close()


def test_stats_reports_saved_sessions():
    rec = _Recorder()
    agg = _make(rec, linger_ms=10.0, max_batch=100, workers=1)
    try:
        agg.submit([f"s{i}" for i in range(20)], "m", None, None)
        time.sleep(0.05)
        st = agg.stats()
        assert st["batches"] >= 1
        assert st["texts"] == 20
        # 单批条数受网关响应计量上限约束（按维度动态算），所以 20 条可能被
        # 切成多批。这里验证机制：省下的 session 数 == 文本数 - 批次数。
        assert st["saved_sessions"] == st["texts"] - st["batches"]
    finally:
        agg.close()


def test_pending_table_is_cleaned_after_completion():
    """RAII：请求结束后 pending 表必须清空，否则长期运行会泄漏。"""
    rec = _Recorder()
    agg = _make(rec, linger_ms=5.0, workers=2)
    try:
        agg.submit([f"p{i}" for i in range(30)], "m", None, None)
        time.sleep(0.05)
        st = agg.stats()
        assert st["inflight_keys"] == 0
        assert st["pending_items"] == 0
    finally:
        agg.close()


def test_split_on_content_error_isolates_bad_text():
    """内容类错误 → 二分拆批，好文本仍拿到结果，坏的被隔离。"""
    calls: list[int] = []

    def flaky(texts, model, dim, task_type, title=None):
        calls.append(len(texts))
        if "bad" in texts and len(texts) > 1:
            raise RuntimeError("bad request: content too long")  # kind == ""
        return [_vec(t) for t in texts], "fake"

    agg = _make(flaky, linger_ms=5.0, max_batch=100, workers=2)
    try:
        texts = [f"ok-{i}" for i in range(7)] + ["bad"]
        out = agg.submit(texts, "m", None, None)
        assert len(out) == 8
        assert out[7] == _vec("bad")
        for i in range(7):
            assert out[i] == _vec(f"ok-{i}")
        # 确实发生了拆批（不止一次 dispatch）
        assert len(calls) > 1
        assert agg.stats()["split_retries"] >= 1
    finally:
        agg.close()


def test_payment_error_is_not_split():
    """payment 类错误必须快速失败，不能拆批放大流量。"""

    class _PayErr(RuntimeError):
        kind = "payment"

    calls: list[int] = []

    def pay_fail(texts, model, dim, task_type, title=None):
        calls.append(len(texts))
        raise _PayErr("no funds")

    agg = _make(pay_fail, linger_ms=5.0, workers=1)
    try:
        with pytest.raises(_PayErr):
            agg.submit([f"t{i}" for i in range(10)], "m", None, None)
        assert calls == [10]  # 只打一次，没有拆批
    finally:
        agg.close()


def test_min_batch_waits_for_more_items():
    """min_batch 护栏：凑不够条数就继续等，把涓流攒成一批。

    每个上游 session 押 0.25 USDT（实测），1 条就发车 = 每条 0.25 U。
    这个测试保证"涓流 5 条只开 1 个 session"。
    """
    rec = _Recorder()
    agg = _make(rec, linger_ms=30.0, workers=2, min_batch=5, max_wait_ms=3000.0)
    try:
        import threading as _th

        results = []
        lock = _th.Lock()

        def one(i):
            v = agg.submit([f"m{i}"], "m", None, None)[0]
            with lock:
                results.append(v)

        ths = []
        for i in range(5):
            t = _th.Thread(target=one, args=(i,))
            t.start()
            ths.append(t)
            time.sleep(0.05)  # 涓流：每 50ms 一条
        for t in ths:
            t.join(20)

        assert len(results) == 5
        # 5 条涓流应该被攒成 1 个上游调用（而不是 5 个）
        assert rec.calls == [5]
    finally:
        agg.close()


def test_max_wait_forces_flush_when_min_batch_unreachable():
    """凑不满 min_batch 时，max_wait 到期必须发车，不能无限等。"""
    rec = _Recorder()
    agg = _make(rec, linger_ms=20.0, workers=2, min_batch=100, max_wait_ms=200.0)
    try:
        t0 = time.perf_counter()
        out = agg.submit(["only-one"], "m", None, None)
        elapsed = time.perf_counter() - t0
        assert out[0] == _vec("only-one")
        # 必须在上限附近返回（200ms max_wait + 余量），不能等到凑满 100
        assert elapsed < 2.0
        assert rec.calls == [1]
    finally:
        agg.close()


def test_min_batch_disabled_flushes_on_linger():
    """min_batch=1（默认）时行为不变：linger 到期就发车。"""
    rec = _Recorder()
    agg = _make(rec, linger_ms=20.0, workers=2, min_batch=1, max_wait_ms=0.0)
    try:
        t0 = time.perf_counter()
        out = agg.submit(["solo"], "m", None, None)
        elapsed = time.perf_counter() - t0
        assert out[0] == _vec("solo")
        assert elapsed < 1.0
    finally:
        agg.close()
