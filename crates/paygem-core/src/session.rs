//! 鲁棒 MPP Session 凭证池 + USDT-only 402 挑战过滤 + 错误分类。
//!
//! 关键并发与鲁棒性工程原则：
//! 1. **每条 session 独立异步 `tokio::sync::Mutex`**：
//!    单条 session 必须严格串行（否则网关回 `402 session_capacity_reserved`），
//!    但不同 channel 互不阻塞。使用 `try_lock_owned()` 优先拿空闲条目（按 LRU 最久未用，
//!    让每条 channel 的闲置计时均匀消耗）。
//! 2. **可配置 TTL + 错峰随机抖动（Jitter）**：
//!    `ttl_s = 0` 表示不主动过期（纯靠 402 自愈）；`ttl_s > 0` 时，每条凭证在写入时分配
//!    `jitter = rand[0, ttl_jitter_s]`，绝不会因为冷清期过后所有 N 条 session 在同一毫秒过期
//!    引发“惊群重开”。
//! 3. **并发 open 闸门（`max_concurrent_open`）**：
//!    旧 Python 版在 `len(pool) < min` 时允许同时放行 `min` 个 `pay fetch` 子进程（每个 37.5MB）。
//!    Rust 版用单独的 `open_semaphore` + `inflight` 限制同时在途 open 数量，避免内存尖峰。
//! 4. **区分 `session_capacity_reserved` 与真正凭证失效**：
//!    偶发收到 `session_capacity_reserved` 时**不销毁**该条凭证（它还活着），只退让重试/换通道；
//!    只有非 capacity_reserved 的 402 / `session_close_pending` / `session_cap_exhausted` 才摘除。
//! 5. **防抖异步持久化 + SIGHUP 热重载**：
//!    `save_debounce_s` 防抖写原子 `.tmp` → `rename`，不在请求关键路径上同步 `fsync`。

use base64::Engine;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, OwnedMutexGuard, RwLock, Semaphore};

use crate::config::SessionPoolConfig;

pub fn now_unix() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    Payment,
    Capacity,
    Transport,
    Other,
}

pub fn classify_error(text: &str) -> ErrorKind {
    let low = text.to_ascii_lowercase();
    if low.contains("session_pool_exhausted") || low.contains("session 池暂无可用容量") {
        return ErrorKind::Capacity;
    }
    static PAY_RE: OnceLock<Regex> = OnceLock::new();
    let re = PAY_RE.get_or_init(|| {
        Regex::new(
            r#"(?ix)
              ["']?custom["']?\s*:\s*(?:1|58)\b
              | invalidpayertokenaccount
              | insufficient\s+funds
              | failed\s+simulation
              | session\s+open\s+failed
              | payment\s+rejected\s+by\s+verifier
            "#,
        )
        .expect("valid payment regex")
    });
    if re.is_match(text) {
        return ErrorKind::Payment;
    }
    for hint in [
        "timeout",
        "timed out",
        "connection reset",
        "temporarily unavailable",
        "502",
        "503",
        "504",
        "rate limit",
        "too many requests",
    ] {
        if low.contains(hint) {
            return ErrorKind::Transport;
        }
    }
    ErrorKind::Other
}

/// 解析 `www-authenticate` 挑战头里的 `request="..."` -> currency 字段。
pub fn filter_challenges_for_mint(challenges: &[String], target_mint: &str) -> Vec<String> {
    static REQ_RE: OnceLock<Regex> = OnceLock::new();
    let re = REQ_RE.get_or_init(|| Regex::new(r#"request="([^"]+)""#).expect("valid req regex"));
    let mut kept = Vec::new();
    for line in challenges {
        if let Some(cap) = re.captures(line) {
            if let Some(m) = cap.get(1) {
                if decode_currency(m.as_str()).as_deref() == Some(target_mint) {
                    kept.push(line.clone());
                }
            }
        }
    }
    kept
}

fn decode_currency(b64_token: &str) -> Option<String> {
    let clean = b64_token.trim().trim_end_matches('=');
    let bytes = base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(clean)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(clean))
        .ok()?;
    let v: Value = serde_json::from_slice(&bytes).ok()?;
    v.get("currency").and_then(Value::as_str).map(str::to_string)
}

pub fn extract_channel_id(auth: &str) -> String {
    let Some((_, tok)) = auth.split_once(' ') else {
        return "?".to_string();
    };
    let clean = tok.trim().trim_end_matches('=');
    let Ok(bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(clean)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(clean))
    else {
        return "?".to_string();
    };
    let Ok(v) = serde_json::from_slice::<Value>(&bytes) else {
        return "?".to_string();
    };
    v.get("payload")
        .and_then(|p| p.get("channelId"))
        .and_then(Value::as_str)
        .map(|s| s.chars().take(12).collect())
        .unwrap_or_else(|| "?".to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedEntry {
    auth: String,
    ts: f64,
    #[serde(default)]
    ch: String,
    #[serde(default)]
    jitter_s: f64,
}

#[derive(Clone)]
pub struct SessionEntry {
    pub auth: String,
    pub ch: String,
    pub ts: f64,
    pub jitter_s: f64,
    pub busy_until: f64,
    pub lock: Arc<Mutex<()>>,
}

impl SessionEntry {
    fn is_expired(&self, now: f64, cfg: &SessionPoolConfig) -> bool {
        if cfg.ttl_s <= 0.0 {
            return false;
        }
        let eff_ttl = (cfg.ttl_s - self.jitter_s).max(1.0);
        now - self.ts > eff_ttl
    }
}

#[derive(Debug)]
pub struct HeldSession {
    pub auth: String,
    pub ch: String,
    pub key: String,
    pub queued: bool,
    _guard: OwnedMutexGuard<()>,
}

#[derive(Debug)]
pub enum PickOutcome {
    Acquired(HeldSession),
    /// 池未饱和或需扩容，由调用方以未认证/pay 路径开新 session（调用完必须归还 `GrowPermit`）
    Grow(GrowPermit),
    /// 池空且正在退避 / 已达上限无法放行，或等待超时
    Exhausted { retry_after_s: u64, reason: String },
}

pub struct GrowPermit {
    pool: Arc<SessionPool>,
    key: String,
    _open_permit: tokio::sync::OwnedSemaphorePermit,
}

impl std::fmt::Debug for GrowPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrowPermit").field("key", &self.key).finish()
    }
}

impl Drop for GrowPermit {
    fn drop(&mut self) {
        let pool = Arc::clone(&self.pool);
        let key = self.key.clone();
        // 同步路径或异步上下文均安全清理计数
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                pool.grow_done(&key).await;
            });
        }
    }
}

#[derive(Default)]
struct GrowState {
    inflight: HashMap<String, usize>,
    blocked_until: HashMap<String, f64>,
    watch: HashMap<String, (f64, usize)>,
    failures: HashMap<String, usize>,
}

#[derive(Default)]
pub struct PoolStats {
    pub sess_hit: AtomicU64,
    pub sess_miss: AtomicU64,
    pub sess_capture: AtomicU64,
    pub sess_queue: AtomicU64,
    pub sess_grow: AtomicU64,
    pub sess_drop: AtomicU64,
    pub sess_keepalive_ok: AtomicU64,
    pub sess_keepalive_drop: AtomicU64,
}

pub struct SessionPool {
    cfg: RwLock<SessionPoolConfig>,
    config_src: RwLock<String>,
    entries: Mutex<HashMap<String, Vec<SessionEntry>>>,
    grow: Mutex<GrowState>,
    open_sem: RwLock<Arc<Semaphore>>,
    session_file: PathBuf,
    last_save: Mutex<f64>,
    pub stats: PoolStats,
}

impl SessionPool {
    pub fn new(cfg: SessionPoolConfig, src: String, session_file: PathBuf) -> Arc<Self> {
        let mut clean = cfg;
        clean.sanitize();
        let open_slots = clean.max_concurrent_open.max(1);
        let pool = Arc::new(Self {
            cfg: RwLock::new(clean),
            config_src: RwLock::new(src),
            entries: Mutex::new(HashMap::new()),
            grow: Mutex::new(GrowState::default()),
            open_sem: RwLock::new(Arc::new(Semaphore::new(open_slots))),
            session_file,
            last_save: Mutex::new(0.0),
            stats: PoolStats::default(),
        });
        pool
    }

    pub async fn load_from_disk(&self) {
        let Ok(raw) = tokio::fs::read_to_string(&self.session_file).await else {
            return;
        };
        let Ok(data) = serde_json::from_str::<HashMap<String, Vec<PersistedEntry>>>(&raw) else {
            return;
        };
        let cfg = self.cfg.read().await.clone();
        let now = now_unix();
        let mut map = self.entries.lock().await;
        let mut kept = 0usize;
        for (k, items) in data {
            let mut list: Vec<SessionEntry> = Vec::new();
            for it in items {
                if it.auth.is_empty() || list.iter().any(|e| e.auth == it.auth) {
                    continue;
                }
                let jitter = if it.jitter_s > 0.0 {
                    it.jitter_s
                } else if cfg.ttl_jitter_s > 0.0 {
                    fastrand::f64() * cfg.ttl_jitter_s
                } else {
                    0.0
                };
                let entry = SessionEntry {
                    auth: it.auth,
                    ch: if it.ch.is_empty() {
                        String::new()
                    } else {
                        it.ch
                    },
                    ts: it.ts,
                    jitter_s: jitter,
                    busy_until: 0.0,
                    lock: Arc::new(Mutex::new(())),
                };
                if entry.is_expired(now, &cfg) {
                    continue;
                }
                let ch = if entry.ch.is_empty() {
                    extract_channel_id(&entry.auth)
                } else {
                    entry.ch.clone()
                };
                list.push(SessionEntry { ch, ..entry });
            }
            list.truncate(cfg.max);
            if !list.is_empty() {
                kept += list.len();
                map.insert(k, list);
            }
        }
        if kept > 0 {
            tracing::info!(
                kept,
                keys = map.len(),
                ttl_s = cfg.ttl_s,
                pool_max = cfg.max,
                "载入磁盘持久化 session 凭证"
            );
        }
    }

    pub async fn reload_config(&self, mut new_cfg: SessionPoolConfig, new_src: String) {
        new_cfg.sanitize();
        let open_slots = new_cfg.max_concurrent_open.max(1);
        {
            let mut w = self.cfg.write().await;
            *w = new_cfg.clone();
        }
        {
            let mut w = self.config_src.write().await;
            *w = new_src.clone();
        }
        {
            let mut sem = self.open_sem.write().await;
            *sem = Arc::new(Semaphore::new(open_slots));
        }
        tracing::info!(
            min = new_cfg.min,
            max = new_cfg.max,
            ttl_s = new_cfg.ttl_s,
            jitter_s = new_cfg.ttl_jitter_s,
            keepalive_s = new_cfg.keepalive_interval_s,
            src = %new_src,
            "SIGHUP 热重载 session_pool 配置完成（在飞凭证不丢弃）"
        );
    }

    pub async fn pick(self: &Arc<Self>, key: &str) -> PickOutcome {
        let cfg = self.cfg.read().await.clone();
        let now = now_unix();

        let (victim_opt, grow_candidate) = {
            let mut map = self.entries.lock().await;
            let pool = map.entry(key.to_string()).or_default();
            let before = pool.len();
            pool.retain(|e| !e.is_expired(now, &cfg));
            let dropped = before - pool.len();
            if pool.is_empty() {
                map.remove(key);
            }
            if dropped > 0 {
                tracing::info!(key, dropped, "本地 TTL 到期清理 session");
            }
            let cur_pool: Vec<SessionEntry> = map.get(key).cloned().unwrap_or_default();

            // 校验观察窗口
            let mut gs = self.grow.lock().await;
            if let Some(&(watch_at, prev_len)) = gs.watch.get(key) {
                if now >= watch_at {
                    gs.watch.remove(key);
                    if cur_pool.len() <= prev_len {
                        let fails_now = {
                            let f = gs.failures.entry(key.to_string()).or_insert(0);
                            *f += 1;
                            *f
                        };
                        if fails_now >= cfg.grow_max_fails {
                            gs.blocked_until
                                .insert(key.to_string(), now + cfg.grow_backoff_s);
                            tracing::warn!(
                                key,
                                fails = fails_now,
                                backoff_s = cfg.grow_backoff_s,
                                "session 扩容连续失败，进入退避"
                            );
                        }
                    }
                }
            }

            // 1) 优先取空闲凭证（跳过刚被网关标记 reserved 的条目，按 LRU 顺序均匀消耗）
            let mut sorted = cur_pool.clone();
            sorted.sort_by(|a, b| a.ts.total_cmp(&b.ts));
            for pass in 0..2 {
                for e in &sorted {
                    if pass == 0 && now < e.busy_until {
                        continue;
                    }
                    if let Ok(guard) = Arc::clone(&e.lock).try_lock_owned() {
                        self.stats.sess_hit.fetch_add(1, Ordering::Relaxed);
                        return PickOutcome::Acquired(HeldSession {
                            auth: e.auth.clone(),
                            ch: e.ch.clone(),
                            key: key.to_string(),
                            queued: false,
                            _guard: guard,
                        });
                    }
                }
            }

            // 2) 全忙或池空 -> 判断能否放行扩容
            if let Some(&until) = gs.blocked_until.get(key) {
                if now >= until {
                    gs.blocked_until.remove(key);
                    gs.failures.remove(key);
                    tracing::info!(key, "扩容退避期满，重置失败计数");
                }
            }
            let blocked = gs
                .blocked_until
                .get(key)
                .is_some_and(|&until| now < until);
            let fails = gs.failures.get(key).copied().unwrap_or(0);
            let inflight = gs.inflight.get(key).copied().unwrap_or(0);
            let can_grow = (!blocked)
                && fails < cfg.grow_max_fails
                && (cur_pool.len() + inflight) < cfg.max
                && (cur_pool.len() < cfg.min || inflight == 0);

            if can_grow {
                let sem = Arc::clone(&*self.open_sem.read().await);
                if let Ok(open_permit) = sem.try_acquire_owned() {
                    *gs.inflight.entry(key.to_string()).or_insert(0) += 1;
                    let len_now = cur_pool.len();
                    gs.watch
                        .entry(key.to_string())
                        .or_insert((now + cfg.grow_settle_s, len_now));
                    self.stats.sess_miss.fetch_add(1, Ordering::Relaxed);
                    self.stats.sess_grow.fetch_add(1, Ordering::Relaxed);
                    (None, Some(open_permit))
                } else {
                    // 并发 open 闸门已满：若池里有条目则排队复用，否则等待其他正在开通道的协程完成后抢空闲条目
                    (sorted.into_iter().next(), None)
                }
            } else {
                (sorted.into_iter().next(), None)
            }
        };

        if let Some(open_permit) = grow_candidate {
            return PickOutcome::Grow(GrowPermit {
                pool: Arc::clone(self),
                key: key.to_string(),
                _open_permit: open_permit,
            });
        }

        let Some(victim) = victim_opt else {
            // 池仍空且当前正有其它请求在开通道（inflight > 0）或并发 open 闸门满：
            // 等待最多 acquire_timeout_s 让在飞 open 捕获结果落池，而不是瞬间把并发打来的客户端直接 503 拒掉！
            let has_inflight_open = {
                let gs = self.grow.lock().await;
                gs.inflight.get(key).copied().unwrap_or(0) > 0
            };
            if has_inflight_open && cfg.acquire_timeout_s > 0.0 {
                let wait_deadline = tokio::time::Instant::now()
                    + Duration::from_secs_f64(cfg.acquire_timeout_s.min(20.0));
                while tokio::time::Instant::now() < wait_deadline {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    let now2 = now_unix();
                    {
                        let map = self.entries.lock().await;
                        if let Some(pool) = map.get(key) {
                            let mut sorted2 = pool.clone();
                            sorted2.sort_by(|a, b| a.ts.total_cmp(&b.ts));
                            for e in &sorted2 {
                                if let Ok(guard) = Arc::clone(&e.lock).try_lock_owned() {
                                    self.stats.sess_hit.fetch_add(1, Ordering::Relaxed);
                                    self.stats.sess_queue.fetch_add(1, Ordering::Relaxed);
                                    return PickOutcome::Acquired(HeldSession {
                                        auth: e.auth.clone(),
                                        ch: e.ch.clone(),
                                        key: key.to_string(),
                                        queued: true,
                                        _guard: guard,
                                    });
                                }
                            }
                        }
                    }
                    let gs = self.grow.lock().await;
                    if gs.inflight.get(key).copied().unwrap_or(0) == 0 {
                        // 所有在飞 open 都结束了：若仍然池空，再看一眼是否因失败进入退避
                        if gs.blocked_until.get(key).is_some_and(|&u| now2 < u)
                            || gs.failures.get(key).copied().unwrap_or(0) >= cfg.grow_max_fails
                        {
                            break;
                        }
                        // 如果既有通道刚刚落池只是全忙，再检查一次
                        let map = self.entries.lock().await;
                        if map.get(key).is_none_or(|p| p.is_empty()) {
                            break;
                        }
                    }
                }
            }

            self.stats.sess_miss.fetch_add(1, Ordering::Relaxed);
            return PickOutcome::Exhausted {
                retry_after_s: cfg.grow_backoff_s.ceil() as u64,
                reason: "session 池暂无可用容量（扩容退避中或并发 open 闸门已满）".to_string(),
            };
        };

        // 3) 池满全忙：按配置排队等待 LRU 条目（带有限超时，绝不无限死等）
        let timeout = Duration::from_secs_f64(cfg.acquire_timeout_s);
        let lock_fut = Arc::clone(&victim.lock).lock_owned();
        match tokio::time::timeout(timeout, lock_fut).await {
            Ok(guard) => {
                self.stats.sess_hit.fetch_add(1, Ordering::Relaxed);
                self.stats.sess_queue.fetch_add(1, Ordering::Relaxed);
                PickOutcome::Acquired(HeldSession {
                    auth: victim.auth,
                    ch: victim.ch,
                    key: key.to_string(),
                    queued: true,
                    _guard: guard,
                })
            }
            Err(_) => PickOutcome::Exhausted {
                retry_after_s: 2,
                reason: format!("等待可用 session 超时 ({:.1}s)", cfg.acquire_timeout_s),
            },
        }
    }

    pub async fn grow_done(&self, key: &str) {
        let mut gs = self.grow.lock().await;
        if let Some(n) = gs.inflight.get_mut(key) {
            if *n > 1 {
                *n -= 1;
            } else {
                gs.inflight.remove(key);
            }
        }
    }

    pub async fn record_success(&self, key: &str, auth: &str) -> bool {
        let cfg = self.cfg.read().await.clone();
        let now = now_unix();
        let ch = extract_channel_id(auth);
        let mut need_save = false;
        let mut added = false;
        {
            let mut map = self.entries.lock().await;
            let pool = map.entry(key.to_string()).or_default();
            if let Some(existing) = pool.iter_mut().find(|e| e.auth == auth) {
                if now - existing.ts > cfg.save_debounce_s {
                    need_save = true;
                }
                existing.ts = now;
            } else {
                if pool.len() >= cfg.max {
                    // 优先淘汰未加锁且最老的条目
                    if let Some((idx, _)) = pool
                        .iter()
                        .enumerate()
                        .filter(|(_, e)| e.lock.try_lock().is_ok())
                        .min_by(|a, b| a.1.ts.total_cmp(&b.1.ts))
                    {
                        let rm = pool.remove(idx);
                        tracing::info!(key, ch = %rm.ch, "池满淘汰旧 session");
                    } else {
                        return false;
                    }
                }
                let jitter = if cfg.ttl_jitter_s > 0.0 {
                    fastrand::f64() * cfg.ttl_jitter_s
                } else {
                    0.0
                };
                pool.push(SessionEntry {
                    auth: auth.to_string(),
                    ch: ch.clone(),
                    ts: now,
                    jitter_s: jitter,
                    busy_until: 0.0,
                    lock: Arc::new(Mutex::new(())),
                });
                added = true;
                need_save = true;
                self.stats.sess_capture.fetch_add(1, Ordering::Relaxed);
                tracing::info!(key, ch = %ch, "捕获新 session 凭证入池");
            }
        }
        if added {
            let mut gs = self.grow.lock().await;
            gs.watch.remove(key);
            gs.failures.remove(key);
        }
        if need_save {
            self.save_to_disk_debounced(added).await;
        }
        added
    }

    pub async fn mark_reserved_busy(&self, key: &str, auth: &str) {
        let now = now_unix();
        let mut map = self.entries.lock().await;
        if let Some(pool) = map.get_mut(key) {
            if let Some(e) = pool.iter_mut().find(|x| x.auth == auth) {
                e.busy_until = now + 1.5;
            }
        }
    }

    pub async fn drop_entry(&self, key: &str, auth: &str, reason: &str) -> bool {
        let ch;
        let dropped = {
            let mut map = self.entries.lock().await;
            if let Some(pool) = map.get_mut(key) {
                let before = pool.len();
                ch = pool
                    .iter()
                    .find(|e| e.auth == auth)
                    .map(|e| e.ch.clone())
                    .unwrap_or_else(|| "?".to_string());
                pool.retain(|e| e.auth != auth);
                let ok = pool.len() != before;
                if pool.is_empty() {
                    map.remove(key);
                }
                ok
            } else {
                ch = "?".to_string();
                false
            }
        };
        if dropped {
            self.stats.sess_drop.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(key, ch = %ch, reason, "摘除失效 session 凭证");
            self.save_to_disk_debounced(true).await;
        }
        dropped
    }

    pub async fn save_to_disk_debounced(&self, force: bool) {
        let cfg = self.cfg.read().await.clone();
        let now = now_unix();
        {
            let mut last = self.last_save.lock().await;
            if !force && (now - *last) < cfg.save_debounce_s {
                return;
            }
            *last = now;
        }
        let snap: HashMap<String, Vec<PersistedEntry>> = {
            let map = self.entries.lock().await;
            map.iter()
                .filter(|(_, v)| !v.is_empty())
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.iter()
                            .map(|e| PersistedEntry {
                                auth: e.auth.clone(),
                                ts: e.ts,
                                ch: e.ch.clone(),
                                jitter_s: e.jitter_s,
                            })
                            .collect(),
                    )
                })
                .collect()
        };
        if let Some(parent) = self.session_file.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        let tmp = PathBuf::from(format!("{}.tmp", self.session_file.display()));
        if let Ok(bytes) = serde_json::to_vec(&snap) {
            if tokio::fs::write(&tmp, &bytes).await.is_ok() {
                let _ = tokio::fs::rename(&tmp, &self.session_file).await;
            }
        }
    }

    /// 找出临近 TTL 边界且空闲的条目，供后台保活任务（若配置启用）续期用。
    pub async fn due_for_keepalive(&self) -> Vec<(String, SessionEntry)> {
        let cfg = self.cfg.read().await.clone();
        if cfg.keepalive_interval_s <= 0.0 || cfg.ttl_s <= 0.0 {
            return Vec::new();
        }
        let now = now_unix();
        let target = cfg.keepalive_count();
        let map = self.entries.lock().await;
        let mut out = Vec::new();
        for (k, pool) in map.iter() {
            let mut candidates: Vec<&SessionEntry> = pool.iter().collect();
            // 优先保活最新鲜的 <= target 条（其余多余的允许自然闲置退出，释放押金）
            candidates.sort_by(|a, b| b.ts.total_cmp(&a.ts));
            for e in candidates.into_iter().take(target) {
                let eff_ttl = (cfg.ttl_s - e.jitter_s).max(1.0);
                let age = now - e.ts;
                if age >= cfg.keepalive_interval_s && age < eff_ttl {
                    out.push((k.clone(), e.clone()));
                }
            }
        }
        out
    }

    pub async fn snapshot(&self) -> Value {
        let cfg = self.cfg.read().await.clone();
        let src = self.config_src.read().await.clone();
        let now = now_unix();
        let keys_json: HashMap<String, Value> = {
            let map = self.entries.lock().await;
            map.iter()
                .map(|(k, v)| {
                    let busy = v.iter().filter(|e| e.lock.try_lock().is_err()).count();
                    let channels: Vec<&str> = v.iter().map(|e| e.ch.as_str()).collect();
                    let max_age = v.iter().map(|e| (now - e.ts).max(0.0)).fold(0.0_f64, f64::max);
                    (
                        k.clone(),
                        json!({
                            "size": v.len(),
                            "busy": busy,
                            "channels": channels,
                            "max_age_s": (max_age * 10.0).round() / 10.0,
                        }),
                    )
                })
                .collect()
        };
        let grow_json = {
            let gs = self.grow.lock().await;
            json!({
                "inflight": gs.inflight,
                "blocked_until": gs.blocked_until,
                "watch": gs.watch,
                "failures": gs.failures,
            })
        };
        let verdict = compute_verdict(&cfg, &keys_json, &grow_json);
        json!({
            "available": true,
            "verdict": verdict,
            "pool_min": cfg.min,
            "pool_max": cfg.max,
            "pool_ceil": cfg.ceil,
            "pool_src": src,
            "ttl_s": cfg.ttl_s,
            "ttl_jitter_s": cfg.ttl_jitter_s,
            "keepalive_interval_s": cfg.keepalive_interval_s,
            "max_concurrent_open": cfg.max_concurrent_open,
            "grow_backoff_s": cfg.grow_backoff_s,
            "grow_settle_s": cfg.grow_settle_s,
            "keys": keys_json,
            "grow": grow_json,
            "stats": {
                "sess_hit": self.stats.sess_hit.load(Ordering::Relaxed),
                "sess_miss": self.stats.sess_miss.load(Ordering::Relaxed),
                "sess_capture": self.stats.sess_capture.load(Ordering::Relaxed),
                "sess_queue": self.stats.sess_queue.load(Ordering::Relaxed),
                "sess_grow": self.stats.sess_grow.load(Ordering::Relaxed),
                "sess_drop": self.stats.sess_drop.load(Ordering::Relaxed),
                "sess_keepalive_ok": self.stats.sess_keepalive_ok.load(Ordering::Relaxed),
                "sess_keepalive_drop": self.stats.sess_keepalive_drop.load(Ordering::Relaxed),
            }
        })
    }
}

fn compute_verdict(cfg: &SessionPoolConfig, keys: &HashMap<String, Value>, grow: &Value) -> String {
    if let Some(fails) = grow.get("failures").and_then(Value::as_object) {
        if let Some((k, v)) = fails.iter().find(|(_, n)| n.as_u64().unwrap_or(0) > 0) {
            return format!("扩容失败 {} 次（{}），检查 USDT 余额/RPC", v.as_u64().unwrap_or(0), k);
        }
    }
    if let Some(blocked) = grow.get("blocked_until").and_then(Value::as_object) {
        if !blocked.is_empty() {
            return "扩容退避中，请稍后重试".to_string();
        }
    }
    let total: usize = keys
        .values()
        .map(|v| v.get("size").and_then(Value::as_u64).unwrap_or(0) as usize)
        .sum();
    let busy: usize = keys
        .values()
        .map(|v| v.get("busy").and_then(Value::as_u64).unwrap_or(0) as usize)
        .sum();
    if total == 0 {
        format!("池空（基线 {}），首个请求将自动建池", cfg.min)
    } else if busy >= total && total >= cfg.max {
        format!("饱和：{busy}/{total} 全忙（已达上限 {}）", cfg.max)
    } else if total < cfg.min {
        format!("偏少：{total} 条（基线 {}），饱和时会补到 {}", cfg.min, cfg.min)
    } else {
        format!("健康：{total} 条活跃凭证（busy={busy}, 上限 {}）", cfg.max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MINT_USDT;

    #[test]
    fn classify_custom_1_and_58_variants() {
        assert_eq!(
            classify_error(r#"InstructionError: [0, {"Custom": 1}]"#),
            ErrorKind::Payment
        );
        assert_eq!(
            classify_error("Custom:58 InvalidPayerTokenAccount"),
            ErrorKind::Payment
        );
        assert_eq!(
            classify_error("503 session_pool_exhausted"),
            ErrorKind::Capacity
        );
        assert_eq!(classify_error("504 gateway timeout"), ErrorKind::Transport);
    }

    #[test]
    fn filter_challenges_keeps_only_usdt() {
        let mk = |mint: &str| {
            let req = base64::engine::general_purpose::STANDARD
                .encode(format!(r#"{{"currency":"{mint}"}}"#));
            format!(r#"Payment id="abc", method="solana", intent="session", request="{req}""#)
        };
        let list = vec![
            mk(crate::config::MINT_USDC),
            mk(MINT_USDT),
            mk(crate::config::MINT_PYUSD),
        ];
        let kept = filter_challenges_for_mint(&list, MINT_USDT);
        assert_eq!(kept.len(), 1);
        assert!(kept[0].contains("Payment id="));
    }

    #[tokio::test]
    async fn pool_staggers_jitter_and_handles_reload_without_dropping() {
        let tmp = std::env::temp_dir().join(format!("pg_sess_{}.json", fastrand::u64(..)));
        let cfg = SessionPoolConfig {
            min: 2,
            max: 4,
            ttl_s: 300.0,
            ttl_jitter_s: 30.0,
            ..Default::default()
        };
        let pool = SessionPool::new(cfg, "test".into(), tmp.clone());
        let k = "POST /v1beta/models/gemini-embedding-2:embedContent";
        assert!(pool.record_success(k, "Payment a1").await);
        assert!(pool.record_success(k, "Payment a2").await);

        let snap1 = pool.snapshot().await;
        assert_eq!(snap1["keys"][k]["size"], 2);

        let new_cfg = SessionPoolConfig {
            min: 3,
            max: 6,
            ttl_s: 600.0,
            ..Default::default()
        };
        pool.reload_config(new_cfg, "sighup".into()).await;
        let snap2 = pool.snapshot().await;
        assert_eq!(snap2["pool_min"], 3);
        assert_eq!(snap2["pool_max"], 6);
        assert_eq!(snap2["ttl_s"], 600.0);
        // 既有凭证完好保留
        assert_eq!(snap2["keys"][k]["size"], 2);

        let _ = std::fs::remove_file(tmp);
    }

    #[tokio::test]
    async fn concurrent_pick_waits_for_inflight_open_instead_of_immediate_503() {
        let tmp = std::env::temp_dir().join(format!("pg_sess_wait_{}.json", fastrand::u64(..)));
        let cfg = SessionPoolConfig {
            min: 4,
            max: 8,
            max_concurrent_open: 1,
            acquire_timeout_s: 3.0,
            ..Default::default()
        };
        let pool = SessionPool::new(cfg, "test".into(), tmp.clone());
        let k = "POST /v1beta/models/gemini-embedding-2:embedContent";

        // 第一个请求拿到唯一的并发 open 名额
        let p1 = pool.pick(k).await;
        let permit = match p1 {
            PickOutcome::Grow(g) => g,
            other => panic!("expected Grow, got {other:?}"),
        };

        // 第二个并发请求在 open_sem 满且池为空时，不该瞬间 Exhausted，而是等 p1 建池落盘后拿到凭证
        let pool2 = Arc::clone(&pool);
        let h2 = tokio::spawn(async move { pool2.pick(k).await });

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(pool.record_success(k, "Payment fresh_1").await);
        drop(permit);

        let p2 = h2.await.unwrap();
        match p2 {
            PickOutcome::Acquired(held) => assert_eq!(held.auth, "Payment fresh_1"),
            other => panic!("expected Acquired after inflight open finished, got {other:?}"),
        }

        let _ = std::fs::remove_file(tmp);
    }
}
