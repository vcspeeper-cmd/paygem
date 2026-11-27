//! 学习 `vcptoolbox` 并发工程范式的客户端与批聚合器：
//!
//! 1. **双阈值攒批（linger + 容量）**：
//!    首个条目启动计时器，后续条目只并入 lane，**绝不重置**截止时间（避免连续涓流导致饿死）；
//!    可选 `min_batch` + `max_wait_ms` 成本护栏（涓流场景等够一批再发，避免每次开一个 0.25 USDT session）。
//! 2. **CRDT 幂等单飞去重（single-flight）**：
//!    同 `(model, dim, task_type, title, text)` 在途请求共享同一个 `watch::Sender` 槽位，零锁阻塞等待。
//! 3. **确定性索引回填**：
//!    并行调度、按原始提交索引写回，保证任意并发下的结果与串行逐字一致。
//! 4. **紧凑 f32 LRU 缓存 + 跨通道故障转移 + 支付/容量快败**。

use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch, Mutex};

use crate::config::Settings;
use crate::gemini::{
    build_batch_embed, build_embed_content, check_dim, embed_path, max_batch_for_dim,
    normalize_model, parse_embeddings, CacheKey, EmbeddingResult, VectorCache,
};
use crate::session::ErrorKind;
use crate::transport::{ChannelPool, PayError, Transport};

type SlotVal = Result<Arc<[f32]>, String>;

#[derive(Clone)]
struct InflightSlot {
    rx: watch::Receiver<Option<SlotVal>>,
}

struct LaneKey {
    model: String,
    dim: usize,
    task_type: Option<String>,
    title: Option<String>,
}

impl LaneKey {
    fn tag(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.model,
            self.dim,
            self.task_type.as_deref().unwrap_or(""),
            self.title.as_deref().unwrap_or("")
        )
    }
}

struct PendingItem {
    text: String,
    tx: watch::Sender<Option<SlotVal>>,
}

struct Lane {
    meta: LaneKey,
    items: Vec<PendingItem>,
    deadline: Instant,
    first_arrival: Instant,
}

struct BatchJob {
    texts: Vec<String>,
    txs: Vec<watch::Sender<Option<SlotVal>>>,
    meta: LaneKey,
}

struct AggCommand {
    texts: Vec<String>,
    meta: LaneKey,
    reply: oneshot::Sender<Vec<InflightSlot>>,
}

pub struct BatchAggregator {
    cmd_tx: mpsc::Sender<AggCommand>,
    pub stats_batches: Arc<AtomicU64>,
    pub stats_saved_sessions: Arc<AtomicU64>,
}

impl BatchAggregator {
    pub fn start(
        client_core: Arc<ClientCore>,
        linger_ms: f64,
        max_batch: usize,
        workers: usize,
        queue_depth: usize,
        min_batch: usize,
        max_wait_ms: f64,
    ) -> Arc<Self> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<AggCommand>(queue_depth.max(8) * 4);
        let (job_tx, job_rx) = mpsc::channel::<BatchJob>(queue_depth.max(4));
        let job_rx = Arc::new(Mutex::new(job_rx));

        let stats_batches = Arc::new(AtomicU64::new(0));
        let stats_saved_sessions = Arc::new(AtomicU64::new(0));
        let sb_clone = Arc::clone(&stats_batches);
        let ss_clone = Arc::clone(&stats_saved_sessions);

        for _ in 0..workers.max(1) {
            let rx = Arc::clone(&job_rx);
            let core = Arc::clone(&client_core);
            tokio::spawn(async move {
                loop {
                    let job = {
                        let mut g = rx.lock().await;
                        g.recv().await
                    };
                    let Some(job) = job else { break };
                    let res = core
                        .embed_chunk_direct(
                            &job.texts,
                            &job.meta.model,
                            job.meta.dim,
                            job.meta.task_type.as_deref(),
                            job.meta.title.as_deref(),
                        )
                        .await;
                    match res {
                        Ok((vecs, _ch)) => {
                            for (tx, v) in job.txs.into_iter().zip(vecs.into_iter()) {
                                let _ = tx.send(Some(Ok(v)));
                            }
                        }
                        Err(e) => {
                            let msg = e.to_string();
                            for tx in job.txs {
                                let _ = tx.send(Some(Err(msg.clone())));
                            }
                        }
                    }
                }
            });
        }

        let linger = Duration::from_secs_f64((linger_ms / 1000.0).max(0.001));
        let max_wait = Duration::from_secs_f64((max_wait_ms / 1000.0).max(0.0));
        tokio::spawn(async move {
            let mut lanes: HashMap<String, Lane> = HashMap::new();
            let mut inflight: HashMap<CacheKey, watch::Receiver<Option<SlotVal>>> = HashMap::new();

            loop {
                let next_wake = lanes
                    .values()
                    .map(|l| {
                        let cap = max_batch.min(max_batch_for_dim(Some(l.meta.dim)).unwrap_or(15));
                        if l.items.len() >= cap {
                            Instant::now()
                        } else if l.items.len() >= min_batch.max(1) || max_wait.is_zero() {
                            l.deadline
                        } else {
                            l.first_arrival + max_wait
                        }
                    })
                    .min();

                let cmd_opt = match next_wake {
                    Some(w) => {
                        let wait_d = w.saturating_duration_since(Instant::now());
                        if wait_d.is_zero() {
                            None
                        } else {
                            match tokio::time::timeout(wait_d, cmd_rx.recv()).await {
                                Ok(Some(c)) => Some(c),
                                Ok(None) => break,
                                Err(_) => None,
                            }
                        }
                    }
                    None => match cmd_rx.recv().await {
                        Some(c) => Some(c),
                        None => break,
                    },
                };

                if let Some(cmd) = cmd_opt {
                    let now = Instant::now();
                    let ltag = cmd.meta.tag();
                    let mut slots = Vec::with_capacity(cmd.texts.len());
                    for t in cmd.texts {
                        let k = CacheKey::new(
                            &cmd.meta.model,
                            cmd.meta.dim,
                            &t,
                            cmd.meta.task_type.as_deref(),
                            cmd.meta.title.as_deref(),
                        );
                        if let Some(rx) = inflight.get(&k) {
                            if rx.borrow().is_none() {
                                ss_clone.fetch_add(1, Ordering::Relaxed);
                                slots.push(InflightSlot { rx: rx.clone() });
                                continue;
                            }
                        }
                        let (tx, rx) = watch::channel(None);
                        inflight.insert(k, rx.clone());
                        slots.push(InflightSlot { rx });

                        let lane = lanes.entry(ltag.clone()).or_insert_with(|| Lane {
                            meta: LaneKey {
                                model: cmd.meta.model.clone(),
                                dim: cmd.meta.dim,
                                task_type: cmd.meta.task_type.clone(),
                                title: cmd.meta.title.clone(),
                            },
                            items: Vec::new(),
                            deadline: now + linger,
                            first_arrival: now,
                        });
                        lane.items.push(PendingItem { text: t, tx });
                    }
                    let _ = cmd.reply.send(slots);
                }

                inflight.retain(|_, rx| rx.borrow().is_none());

                let now = Instant::now();
                let keys: Vec<String> = lanes.keys().cloned().collect();
                for k in keys {
                    let Some(lane) = lanes.get_mut(&k) else { continue };
                    let cap = max_batch.min(max_batch_for_dim(Some(lane.meta.dim)).unwrap_or(15));
                    let due = lane.items.len() >= cap
                        || (now >= lane.deadline
                            && (lane.items.len() >= min_batch.max(1)
                                || max_wait.is_zero()
                                || now >= lane.first_arrival + max_wait));
                    if !due {
                        continue;
                    }
                    while !lane.items.is_empty() {
                        let take_n = lane.items.len().min(cap);
                        if take_n < cap && now < lane.deadline {
                            break;
                        }
                        let chunk: Vec<PendingItem> = lane.items.drain(..take_n).collect();
                        if chunk.len() > 1 {
                            ss_clone.fetch_add((chunk.len() - 1) as u64, Ordering::Relaxed);
                        }
                        sb_clone.fetch_add(1, Ordering::Relaxed);
                        let (texts, txs): (Vec<String>, Vec<watch::Sender<Option<SlotVal>>>) =
                            chunk.into_iter().map(|it| (it.text, it.tx)).unzip();
                        let job = BatchJob {
                            texts,
                            txs,
                            meta: LaneKey {
                                model: lane.meta.model.clone(),
                                dim: lane.meta.dim,
                                task_type: lane.meta.task_type.clone(),
                                title: lane.meta.title.clone(),
                            },
                        };
                        let _ = job_tx.send(job).await;
                    }
                    if lane.items.is_empty() {
                        lanes.remove(&k);
                    } else {
                        lane.deadline = now + linger;
                        lane.first_arrival = now;
                    }
                }
            }
        });

        Arc::new(Self {
            cmd_tx,
            stats_batches,
            stats_saved_sessions,
        })
    }

    pub async fn submit(
        &self,
        texts: Vec<String>,
        model: &str,
        dim: usize,
        task_type: Option<&str>,
        title: Option<&str>,
        timeout: Duration,
    ) -> Result<Vec<Arc<[f32]>>, PayError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(AggCommand {
                texts,
                meta: LaneKey {
                    model: model.to_string(),
                    dim,
                    task_type: task_type.map(str::to_string),
                    title: title.map(str::to_string),
                },
                reply: reply_tx,
            })
            .await
            .map_err(|_| PayError::other("aggregator closed", false, ""))?;

        let slots = reply_rx
            .await
            .map_err(|_| PayError::other("aggregator dropped", false, ""))?;

        let mut out = Vec::with_capacity(slots.len());
        let deadline = Instant::now() + timeout;
        for mut s in slots {
            loop {
                if let Some(res) = s.rx.borrow_and_update().clone() {
                    match res {
                        Ok(v) => {
                            out.push(v);
                            break;
                        }
                        Err(e) => {
                            let k = crate::session::classify_error(&e);
                            return Err(PayError {
                                message: e.clone(),
                                kind: k,
                                retryable: k == ErrorKind::Transport,
                                raw: e,
                            });
                        }
                    }
                }
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    return Err(PayError::transport("聚合器等待超时", "timeout"));
                }
                if tokio::time::timeout(rem, s.rx.changed()).await.is_err() {
                    return Err(PayError::transport("聚合器等待超时", "timeout"));
                }
            }
        }
        Ok(out)
    }
}

pub struct ClientCore {
    pub settings: Settings,
    pub pool: Arc<ChannelPool>,
    pub transport: Arc<Transport>,
    pub cache: VectorCache,
    pub max_retries: usize,
    pub calls: AtomicU64,
    pub texts: AtomicU64,
    pub cache_hits: AtomicU64,
    pub errors: AtomicU64,
    pub dedup_saved: AtomicU64,
    inflight: Mutex<HashMap<CacheKey, watch::Receiver<Option<SlotVal>>>>,
}

impl ClientCore {
    pub fn new(settings: Settings) -> anyhow::Result<Arc<Self>> {
        let pool = ChannelPool::new(settings.channel_cfgs());
        let sessions = crate::session::SessionPool::new(
            settings.session_pool.clone(),
            settings.config_source.clone(),
            std::path::PathBuf::from(&settings.session_file),
        );
        let transport = Transport::new(&settings, sessions)?;
        let cache = VectorCache::new(settings.cache_size, settings.cache_budget_bytes());
        Ok(Arc::new(Self {
            settings,
            pool,
            transport,
            cache,
            max_retries: 4,
            calls: AtomicU64::new(0),
            texts: AtomicU64::new(0),
            cache_hits: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            dedup_saved: AtomicU64::new(0),
            inflight: Mutex::new(HashMap::new()),
        }))
    }

    pub async fn embed_chunk_direct(
        &self,
        chunk: &[String],
        model: &str,
        dim: usize,
        task_type: Option<&str>,
        title: Option<&str>,
    ) -> Result<(Vec<Arc<[f32]>>, String), PayError> {
        let mut last_err: Option<PayError> = None;
        for attempt in 0..self.max_retries {
            let (blocked, reason) = self.pool.payment_block_info().await;
            if blocked > 0.0 {
                let tail = if reason.is_empty() {
                    String::new()
                } else {
                    format!("：{reason}")
                };
                return Err(PayError::payment(
                    format!("支付不可用（约 {blocked:.1}s 后重试）{tail}"),
                    reason,
                ));
            }
            let ch = self
                .pool
                .acquire(Duration::from_secs_f64(
                    self.settings.session_pool.acquire_timeout_s.max(5.0),
                ))
                .await
                .ok_or_else(|| {
                    PayError::transport("通道池全部冷却/满载，等待可用通道超时", "")
                })?;

            let body = if chunk.len() == 1 {
                build_embed_content(model, &chunk[0], Some(dim), task_type, title)
            } else {
                build_batch_embed(model, chunk, Some(dim), task_type, title)
                    .map_err(|e| PayError::other(e.to_string(), false, ""))?
            };
            let path = embed_path(model, chunk.len() > 1);
            let res = self.transport.post(&path, &body, ch.account()).await;
            match res {
                Ok((payload, lat_ms)) => match parse_embeddings(&payload, chunk.len()) {
                    Ok(vecs) => {
                        self.pool
                            .release(
                                &ch,
                                true,
                                lat_ms,
                                chunk.len(),
                                "",
                                ErrorKind::Other,
                                &self.settings.session_pool,
                            )
                            .await;
                        return Ok((vecs, ch.name().to_string()));
                    }
                    Err(e) => {
                        let err = PayError::other(e.to_string(), true, "");
                        self.pool
                            .release(
                                &ch,
                                false,
                                lat_ms,
                                chunk.len(),
                                &err.message,
                                ErrorKind::Other,
                                &self.settings.session_pool,
                            )
                            .await;
                        last_err = Some(err);
                    }
                },
                Err(err) => {
                    let is_reserved = err
                        .raw
                        .to_ascii_lowercase()
                        .contains("session_capacity_reserved")
                        || err
                            .message
                            .to_ascii_lowercase()
                            .contains("session_capacity_reserved");
                    let rel_kind = if is_reserved {
                        ErrorKind::Capacity
                    } else {
                        err.kind
                    };
                    self.pool
                        .release(
                            &ch,
                            false,
                            0.0,
                            chunk.len(),
                            &err.message,
                            rel_kind,
                            &self.settings.session_pool,
                        )
                        .await;
                    // session_capacity_reserved 是某条旧 session 暂忙，已标记 busy_until 并可重试切换其他 session，不该直接终止请求
                    if err.kind == ErrorKind::Payment
                        || (err.kind == ErrorKind::Capacity && !is_reserved)
                        || !err.retryable
                    {
                        return Err(err);
                    }
                    last_err = Some(err);
                }
            }
            if attempt + 1 < self.max_retries {
                let backoff = (0.15 * 2.0_f64.powi(attempt as i32)).min(2.0);
                tokio::time::sleep(Duration::from_secs_f64(backoff)).await;
            }
        }
        Err(last_err.unwrap_or_else(|| PayError::transport("重试后仍失败", "")))
    }
}

pub struct EmbeddingClient {
    pub core: Arc<ClientCore>,
    aggregator: Option<Arc<BatchAggregator>>,
}

pub async fn embed_chunk_with_dedup_core(
    core: &ClientCore,
    chunk: &[String],
    model: &str,
    dim: usize,
    task_type: Option<&str>,
    title: Option<&str>,
) -> Result<(Vec<Arc<[f32]>>, String), PayError> {
    if !core.settings.dedup_inflight || chunk.len() <= 1 {
        return core
            .embed_chunk_direct(chunk, model, dim, task_type, title)
            .await;
    }
    let keys: Vec<CacheKey> = chunk
        .iter()
        .map(|t| CacheKey::new(model, dim, t, task_type, title))
        .collect();

    let mut mine_idx = Vec::new();
    let mut mine_txs = Vec::new();
    let mut waits: HashMap<CacheKey, watch::Receiver<Option<SlotVal>>> = HashMap::new();
    {
        let mut inf = core.inflight.lock().await;
        for (i, k) in keys.iter().enumerate() {
            if let Some(rx) = inf.get(k) {
                waits.insert(k.clone(), rx.clone());
            } else {
                let (tx, rx) = watch::channel(None);
                inf.insert(k.clone(), rx);
                mine_idx.push(i);
                mine_txs.push(tx);
            }
        }
    }

    let mut results: Vec<Option<Arc<[f32]>>> = vec![None; chunk.len()];
    let mut ch_name = "dedup".to_string();

    if !mine_idx.is_empty() {
        let sub: Vec<String> = mine_idx.iter().map(|&i| chunk[i].clone()).collect();
        match core
            .embed_chunk_direct(&sub, model, dim, task_type, title)
            .await
        {
            Ok((vecs, cn)) => {
                ch_name = cn;
                let mut inf = core.inflight.lock().await;
                for ((&orig_i, tx), vec) in
                    mine_idx.iter().zip(mine_txs.into_iter()).zip(vecs.into_iter())
                {
                    inf.remove(&keys[orig_i]);
                    results[orig_i] = Some(Arc::clone(&vec));
                    let _ = tx.send(Some(Ok(vec)));
                }
            }
            Err(e) => {
                let msg = e.message.clone();
                let mut inf = core.inflight.lock().await;
                for (&orig_i, tx) in mine_idx.iter().zip(mine_txs.into_iter()) {
                    inf.remove(&keys[orig_i]);
                    let _ = tx.send(Some(Err(msg.clone())));
                }
                return Err(e);
            }
        }
    }

    if !waits.is_empty() {
        core.dedup_saved
            .fetch_add(waits.len() as u64, Ordering::Relaxed);
        let timeout = Duration::from_secs_f64(core.settings.timeout_s);
        for (i, k) in keys.iter().enumerate() {
            if results[i].is_some() {
                continue;
            }
            if let Some(rx) = waits.get_mut(k) {
                let mut rx_c = rx.clone();
                let val = loop {
                    if let Some(v) = rx_c.borrow_and_update().clone() {
                        break v;
                    }
                    if tokio::time::timeout(timeout, rx_c.changed()).await.is_err() {
                        return Err(PayError::transport("去重等待超时", "timeout"));
                    }
                };
                match val {
                    Ok(v) => results[i] = Some(v),
                    Err(e) => {
                        let kind = crate::session::classify_error(&e);
                        return Err(PayError {
                            message: e.clone(),
                            kind,
                            retryable: kind == ErrorKind::Transport,
                            raw: e,
                        });
                    }
                }
            }
        }
    }

    let final_vecs = results
        .into_iter()
        .map(|o| o.unwrap_or_else(|| Arc::from(Vec::new())))
        .collect();
    Ok((final_vecs, ch_name))
}

impl EmbeddingClient {
    pub fn new(settings: Settings) -> anyhow::Result<Arc<Self>> {
        let core = ClientCore::new(settings.clone())?;
        let aggregator = if settings.aggregate_enabled {
            Some(BatchAggregator::start(
                Arc::clone(&core),
                settings.aggregate_linger_ms,
                settings.aggregate_max_batch,
                settings.aggregate_workers,
                settings.aggregate_queue_depth,
                settings.aggregate_min_batch,
                settings.aggregate_max_wait_ms,
            ))
        } else {
            None
        };
        Ok(Arc::new(Self { core, aggregator }))
    }

    pub async fn embed(
        &self,
        texts: Vec<String>,
        model: Option<&str>,
        output_dim: Option<usize>,
        task_type: Option<&str>,
        title: Option<&str>,
    ) -> Result<EmbeddingResult, PayError> {
        let model = normalize_model(model.unwrap_or(&self.core.settings.model));
        if texts.is_empty() {
            return Ok(EmbeddingResult {
                vectors: Vec::new(),
                model,
                dim: 0,
                cached: 0,
                computed: 0,
                batches: 0,
                latency_ms: 0.0,
                channels_used: Vec::new(),
            });
        }
        let dim = check_dim(output_dim.or(self.core.settings.output_dimensionality))
            .map_err(|e| PayError::other(e.to_string(), false, ""))?;
        let t0 = Instant::now();

        let mut out: Vec<Option<Arc<[f32]>>> = vec![None; texts.len()];
        let mut missing_order: Vec<String> = Vec::new();
        let mut missing_idx: HashMap<String, Vec<usize>> = HashMap::new();
        let mut cached = 0usize;

        for (i, t) in texts.iter().enumerate() {
            let ck = CacheKey::new(&model, dim, t, task_type, title);
            if let Some(v) = self.core.cache.get(&ck) {
                out[i] = Some(v);
                cached += 1;
            } else {
                missing_idx
                    .entry(t.clone())
                    .or_insert_with(|| {
                        missing_order.push(t.clone());
                        Vec::new()
                    })
                    .push(i);
            }
        }

        let mut batches = 0usize;
        let mut channels_used = Vec::new();
        let computed = missing_order.len();

        if !missing_order.is_empty() {
            if let Some(agg) = &self.aggregator {
                let vecs = agg
                    .submit(
                        missing_order.clone(),
                        &model,
                        dim,
                        task_type,
                        title,
                        Duration::from_secs_f64(self.core.settings.timeout_s),
                    )
                    .await
                    .inspect_err(|_| {
                        self.core.errors.fetch_add(1, Ordering::Relaxed);
                    })?;
                batches = 1;
                channels_used.push("aggregate".to_string());
                for (text, vec) in missing_order.into_iter().zip(vecs.into_iter()) {
                    let ck = CacheKey::new(&model, dim, &text, task_type, title);
                    self.core.cache.put(ck, Arc::clone(&vec));
                    if let Some(idxs) = missing_idx.get(&text) {
                        for &idx in idxs {
                            out[idx] = Some(Arc::clone(&vec));
                        }
                    }
                }
            } else {
                let bs = max_batch_for_dim(Some(dim))
                    .unwrap_or(15)
                    .min(self.core.settings.batch_size.max(1));
                let chunks: Vec<Vec<String>> =
                    missing_order.chunks(bs).map(|c| c.to_vec()).collect();
                if chunks.len() <= 1 {
                    let (vecs, ch_name) = self
                        .embed_with_dedup(&chunks[0], &model, dim, task_type, title)
                        .await
                        .inspect_err(|_| {
                            self.core.errors.fetch_add(1, Ordering::Relaxed);
                        })?;
                    batches = 1;
                    channels_used.push(ch_name);
                    for (text, vec) in chunks[0].iter().zip(vecs.into_iter()) {
                        let ck = CacheKey::new(&model, dim, text, task_type, title);
                        self.core.cache.put(ck, Arc::clone(&vec));
                        if let Some(idxs) = missing_idx.get(text) {
                            for &idx in idxs {
                                out[idx] = Some(Arc::clone(&vec));
                            }
                        }
                    }
                } else {
                    // 多切片真并发扇出（如单次请求传了 60 条文本 → 4 个 15 条切片并行打不同 session，按原序回填）
                    let mut set = tokio::task::JoinSet::new();
                    for (ci, chunk) in chunks.iter().cloned().enumerate() {
                        let core = Arc::clone(&self.core);
                        let m = model.clone();
                        let tt = task_type.map(str::to_string);
                        let tl = title.map(str::to_string);
                        let dedup = self.core.settings.dedup_inflight;
                        set.spawn(async move {
                            let res = if dedup && chunk.len() > 1 {
                                embed_chunk_with_dedup_core(
                                    &core,
                                    &chunk,
                                    &m,
                                    dim,
                                    tt.as_deref(),
                                    tl.as_deref(),
                                )
                                .await
                            } else {
                                core.embed_chunk_direct(
                                    &chunk,
                                    &m,
                                    dim,
                                    tt.as_deref(),
                                    tl.as_deref(),
                                )
                                .await
                            };
                            (ci, res)
                        });
                    }
                    let mut ordered: Vec<Option<Result<(Vec<Arc<[f32]>>, String), PayError>>> =
                        vec![None; chunks.len()];
                    while let Some(joined) = set.join_next().await {
                        match joined {
                            Ok((ci, res)) => ordered[ci] = Some(res),
                            Err(e) => return Err(PayError::other(format!("chunk task failed: {e}"), true, "")),
                        }
                    }
                    for (chunk, res_opt) in chunks.iter().zip(ordered.into_iter()) {
                        let res = res_opt.unwrap_or_else(|| Err(PayError::other("missing chunk result", true, "")));
                        let (vecs, ch_name) = res.inspect_err(|_| {
                            self.core.errors.fetch_add(1, Ordering::Relaxed);
                        })?;
                        batches += 1;
                        channels_used.push(ch_name);
                        for (text, vec) in chunk.iter().zip(vecs.into_iter()) {
                            let ck = CacheKey::new(&model, dim, text, task_type, title);
                            self.core.cache.put(ck, Arc::clone(&vec));
                            if let Some(idxs) = missing_idx.get(text) {
                                for &idx in idxs {
                                    out[idx] = Some(Arc::clone(&vec));
                                }
                            }
                        }
                    }
                }
            }
        }

        let vectors: Vec<Vec<f32>> = out
            .into_iter()
            .map(|o| o.map(|a| a.to_vec()).unwrap_or_default())
            .collect();
        self.core.calls.fetch_add(1, Ordering::Relaxed);
        self.core
            .texts
            .fetch_add(texts.len() as u64, Ordering::Relaxed);
        self.core
            .cache_hits
            .fetch_add(cached as u64, Ordering::Relaxed);

        Ok(EmbeddingResult {
            vectors,
            model,
            dim,
            cached,
            computed,
            batches,
            latency_ms: t0.elapsed().as_secs_f64() * 1000.0,
            channels_used,
        })
    }

    async fn embed_with_dedup(
        &self,
        chunk: &[String],
        model: &str,
        dim: usize,
        task_type: Option<&str>,
        title: Option<&str>,
    ) -> Result<(Vec<Arc<[f32]>>, String), PayError> {
        embed_chunk_with_dedup_core(&self.core, chunk, model, dim, task_type, title).await
    }

    pub async fn stats_json(&self) -> Value {
        let cs = self.core.cache.stats();
        let pool_snap = self.core.pool.snapshot().await;
        let sess_snap = self.core.transport.sessions.snapshot().await;
        let mut out = json!({
            "calls": self.core.calls.load(Ordering::Relaxed),
            "texts": self.core.texts.load(Ordering::Relaxed),
            "cache_hits": self.core.cache_hits.load(Ordering::Relaxed),
            "errors": self.core.errors.load(Ordering::Relaxed),
            "dedup_saved": self.core.dedup_saved.load(Ordering::Relaxed),
            "cache_entries": cs.entries,
            "cache_used_bytes": cs.used_bytes,
            "cache_max_bytes": cs.max_bytes,
            "pool": pool_snap,
            "sessions": sess_snap,
            "upstream_requests": self.core.transport.stats_upstream_req.load(Ordering::Relaxed),
        });
        if let Some(agg) = &self.aggregator {
            out["aggregator"] = json!({
                "batches": agg.stats_batches.load(Ordering::Relaxed),
                "saved_sessions": agg.stats_saved_sessions.load(Ordering::Relaxed),
            });
        }
        out
    }
}
