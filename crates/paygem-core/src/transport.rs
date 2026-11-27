//! 通道健康与限流调度器 + 上游传输（直接 HTTP Keep-Alive 池 + `pay fetch` 子进程按需开 session）。
//!
//! 关键并发与资源原则：
//! - 稳态（池命中）：**0 个子进程**，单次异步 HTTP/TLS keep-alive 直打真实上游，带 `SessionPool` 凭证注入与串行化保护。
//! - 仅在冷启动/凭证失效且拿到 `GrowPermit` 时：调用一次官方 `pay fetch`（指向本机回环拦截端），
//!   让官方二进制签名并提交开通道交易，捕获新 `Authorization: Payment ...` 凭证入池；后续数百上千请求零子进程复用。
//! - 区分 `session_capacity_reserved`（不毁凭证）与真正 `402` 失效（立即摘除并重试）。

use serde::Serialize;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::sync::{Mutex, Notify};

use crate::config::{resolve_mint, ChannelConfig, SessionPoolConfig, Settings};
use crate::session::{classify_error, filter_challenges_for_mint, ErrorKind, PickOutcome, SessionPool};

#[derive(Debug, Clone)]
pub struct PayError {
    pub message: String,
    pub kind: ErrorKind,
    pub retryable: bool,
    pub raw: String,
}

impl std::fmt::Display for PayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for PayError {}

impl PayError {
    pub fn payment(msg: impl Into<String>, raw: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            kind: ErrorKind::Payment,
            retryable: false,
            raw: raw.into(),
        }
    }
    pub fn capacity(msg: impl Into<String>, raw: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            kind: ErrorKind::Capacity,
            retryable: false,
            raw: raw.into(),
        }
    }
    pub fn transport(msg: impl Into<String>, raw: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            kind: ErrorKind::Transport,
            retryable: true,
            raw: raw.into(),
        }
    }
    pub fn other(msg: impl Into<String>, retryable: bool, raw: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            kind: ErrorKind::Other,
            retryable,
            raw: raw.into(),
        }
    }
}

#[derive(Debug, Default, Serialize)]
pub struct ChannelStatsSnap {
    pub requests: u64,
    pub successes: u64,
    pub failures: u64,
    pub texts: u64,
    pub avg_latency_ms: f64,
    pub last_error: String,
}

struct ChannelInner {
    inflight: usize,
    consecutive_failures: usize,
    cooldown_until: Option<Instant>,
    payment_blocked_until: Option<Instant>,
    payment_blocked_reason: String,
    window: VecDeque<Instant>,
    requests: u64,
    successes: u64,
    failures: u64,
    texts: u64,
    total_latency_ms: f64,
    last_error: String,
}

pub struct Channel {
    pub cfg: ChannelConfig,
    inner: Mutex<ChannelInner>,
}

impl Channel {
    pub fn new(cfg: ChannelConfig) -> Self {
        Self {
            cfg: cfg.normalized(),
            inner: Mutex::new(ChannelInner {
                inflight: 0,
                consecutive_failures: 0,
                cooldown_until: None,
                payment_blocked_until: None,
                payment_blocked_reason: String::new(),
                window: VecDeque::new(),
                requests: 0,
                successes: 0,
                failures: 0,
                texts: 0,
                total_latency_ms: 0.0,
                last_error: String::new(),
            }),
        }
    }

    pub fn name(&self) -> &str {
        &self.cfg.name
    }

    pub fn account(&self) -> &str {
        self.cfg.account_name()
    }

    async fn try_acquire(&self, now: Instant) -> Option<f64> {
        let mut g = self.inner.lock().await;
        if g.cooldown_until.is_some_and(|t| now < t) {
            return None;
        }
        if g.inflight >= self.cfg.max_concurrency {
            return None;
        }
        while let Some(&front) = g.window.front() {
            if now.duration_since(front).as_secs_f64() > 1.0 {
                g.window.pop_front();
            } else {
                break;
            }
        }
        let rate_cap = self.cfg.rate_per_sec.max(1.0) as usize;
        if g.window.len() >= rate_cap {
            return None;
        }
        let load = (g.inflight as f64 + 0.35 * g.window.len() as f64)
            / (self.cfg.max_concurrency.max(1) as f64)
            / self.cfg.weight;
        g.inflight += 1;
        g.window.push_back(now);
        g.requests += 1;
        Some(load)
    }

    async fn peek_load(&self, now: Instant) -> Option<f64> {
        let mut g = self.inner.lock().await;
        if g.cooldown_until.is_some_and(|t| now < t) {
            return None;
        }
        if g.inflight >= self.cfg.max_concurrency {
            return None;
        }
        while let Some(&front) = g.window.front() {
            if now.duration_since(front).as_secs_f64() > 1.0 {
                g.window.pop_front();
            } else {
                break;
            }
        }
        let rate_cap = self.cfg.rate_per_sec.max(1.0) as usize;
        if g.window.len() >= rate_cap {
            return None;
        }
        Some(
            (g.inflight as f64 + 0.35 * g.window.len() as f64)
                / (self.cfg.max_concurrency.max(1) as f64)
                / self.cfg.weight,
        )
    }

    async fn release(
        &self,
        ok: bool,
        latency_ms: f64,
        texts: usize,
        err: &str,
        kind: ErrorKind,
        pool_cfg: &SessionPoolConfig,
    ) {
        let mut g = self.inner.lock().await;
        g.inflight = g.inflight.saturating_sub(1);
        if ok {
            g.successes += 1;
            g.total_latency_ms += latency_ms;
            g.texts += texts as u64;
            g.consecutive_failures = 0;
            g.cooldown_until = None;
            g.payment_blocked_until = None;
            g.payment_blocked_reason.clear();
        } else {
            g.failures += 1;
            g.last_error = err.chars().take(300).collect();
            match kind {
                ErrorKind::Payment => {
                    g.payment_blocked_until =
                        Some(Instant::now() + Duration::from_secs_f64(pool_cfg.payment_block_s));
                    g.payment_blocked_reason = g.last_error.clone();
                }
                ErrorKind::Capacity => {}
                _ => {
                    g.consecutive_failures += 1;
                    if g.consecutive_failures >= pool_cfg.fail_threshold {
                        let exp = (g.consecutive_failures - pool_cfg.fail_threshold).min(10) as i32;
                        let backoff = (pool_cfg.cooldown_base_s * 2.0_f64.powi(exp))
                            .min(pool_cfg.cooldown_max_s);
                        g.cooldown_until = Some(Instant::now() + Duration::from_secs_f64(backoff));
                    }
                }
            }
        }
    }

    async fn state_json(&self) -> Value {
        let now = Instant::now();
        let g = self.inner.lock().await;
        let cd_left = g
            .cooldown_until
            .and_then(|t| t.checked_duration_since(now))
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let pb_left = g
            .payment_blocked_until
            .and_then(|t| t.checked_duration_since(now))
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        let avg = if g.successes > 0 {
            g.total_latency_ms / g.successes as f64
        } else {
            0.0
        };
        json!({
            "name": self.cfg.name,
            "account": self.account(),
            "inflight": g.inflight,
            "max_concurrency": self.cfg.max_concurrency,
            "rate_per_sec": self.cfg.rate_per_sec,
            "weight": self.cfg.weight,
            "healthy": cd_left == 0.0,
            "cooldown_s_left": (cd_left * 100.0).round() / 100.0,
            "payment_blocked_s_left": (pb_left * 100.0).round() / 100.0,
            "consecutive_failures": g.consecutive_failures,
            "requests": g.requests,
            "successes": g.successes,
            "failures": g.failures,
            "texts": g.texts,
            "avg_latency_ms": (avg * 100.0).round() / 100.0,
            "last_error": g.last_error,
        })
    }
}

pub struct ChannelPool {
    channels: Vec<Arc<Channel>>,
    notify: Notify,
}

impl ChannelPool {
    pub fn new(cfgs: Vec<ChannelConfig>) -> Arc<Self> {
        let list = if cfgs.is_empty() {
            vec![Arc::new(Channel::new(ChannelConfig::default()))]
        } else {
            cfgs.into_iter().map(|c| Arc::new(Channel::new(c))).collect()
        };
        Arc::new(Self {
            channels: list,
            notify: Notify::new(),
        })
    }

    pub fn len(&self) -> usize {
        self.channels.len()
    }

    pub fn is_empty(&self) -> bool {
        self.channels.is_empty()
    }

    pub async fn payment_block_info(&self) -> (f64, String) {
        let now = Instant::now();
        let mut best_left = 0.0_f64;
        let mut best_reason = String::new();
        for ch in &self.channels {
            let g = ch.inner.lock().await;
            if let Some(until) = g.payment_blocked_until {
                if let Some(d) = until.checked_duration_since(now) {
                    let s = d.as_secs_f64();
                    if s > best_left {
                        best_left = s;
                        best_reason = if g.payment_blocked_reason.is_empty() {
                            g.last_error.clone()
                        } else {
                            g.payment_blocked_reason.clone()
                        };
                    }
                }
            }
        }
        (best_left, best_reason)
    }

    pub async fn acquire(&self, timeout: Duration) -> Option<Arc<Channel>> {
        let deadline = Instant::now() + timeout;
        loop {
            let now = Instant::now();
            let mut best: Option<(f64, Arc<Channel>)> = None;
            for ch in &self.channels {
                if let Some(load) = ch.peek_load(now).await {
                    let take = match &best {
                        None => true,
                        Some((bl, _)) => load < *bl,
                    };
                    if take {
                        best = Some((load, Arc::clone(ch)));
                    }
                }
            }
            if let Some((_, ch)) = best {
                if ch.try_acquire(now).await.is_some() {
                    return Some(ch);
                }
            }
            if Instant::now() >= deadline {
                return None;
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(rem.min(Duration::from_millis(50)), self.notify.notified()).await;
        }
    }

    pub async fn release(
        &self,
        ch: &Channel,
        ok: bool,
        latency_ms: f64,
        texts: usize,
        err: &str,
        kind: ErrorKind,
        pool_cfg: &SessionPoolConfig,
    ) {
        ch.release(ok, latency_ms, texts, err, kind, pool_cfg).await;
        self.notify.notify_waiters();
    }

    pub async fn snapshot(&self) -> Value {
        let mut states = Vec::with_capacity(self.channels.len());
        let mut total_conc = 0usize;
        let mut inflight = 0usize;
        let mut healthy = 0usize;
        for ch in &self.channels {
            let s = ch.state_json().await;
            total_conc += s["max_concurrency"].as_u64().unwrap_or(0) as usize;
            inflight += s["inflight"].as_u64().unwrap_or(0) as usize;
            if s["healthy"].as_bool().unwrap_or(false) {
                healthy += 1;
            }
            states.push(s);
        }
        json!({
            "channels": states,
            "total_concurrency": total_conc,
            "inflight": inflight,
            "healthy": healthy,
        })
    }
}

pub struct Transport {
    http: reqwest::Client,
    upstream: String,
    target_mint: String,
    mint_label: String,
    pay_bin: String,
    rpc_url: String,
    timeout_s: f64,
    mode: String,
    pub sessions: Arc<SessionPool>,
    pub stats_upstream_req: AtomicU64,
}

impl Transport {
    pub fn new(settings: &Settings, sessions: Arc<SessionPool>) -> anyhow::Result<Arc<Self>> {
        let (target_mint, mint_label) = resolve_mint(&settings.mint);
        let http = reqwest::Client::builder()
            .pool_idle_timeout(Duration::from_secs_f64(
                settings.upstream_pool_idle_timeout_s.max(5.0),
            ))
            .pool_max_idle_per_host(settings.upstream_pool_max_idle_per_host.max(4))
            .tcp_nodelay(true)
            .timeout(Duration::from_secs_f64(settings.upstream_timeout_s.max(5.0)))
            .build()?;

        let upstream = settings.effective_upstream().to_string();
        Ok(Arc::new(Self {
            http,
            upstream,
            target_mint,
            mint_label,
            pay_bin: settings.pay_bin.clone(),
            rpc_url: settings.rpc_url.clone(),
            timeout_s: settings.timeout_s,
            mode: settings.transport.to_ascii_lowercase(),
            sessions,
            stats_upstream_req: AtomicU64::new(0),
        }))
    }

    pub fn upstream_base(&self) -> &str {
        &self.upstream
    }

    pub async fn post(&self, path: &str, body: &Value, account: &str) -> Result<(Value, f64), PayError> {
        let t0 = Instant::now();
        let key = format!("POST {}", path.split('?').next().unwrap_or(path));
        let url = format!("{}{}", self.upstream, path);
        let body_bytes = serde_json::to_vec(body)
            .map_err(|e| PayError::other(format!("serialize body failed: {e}"), false, ""))?;

        if self.mode == "direct" {
            let (code, _, raw) = self.upstream_post(&url, &body_bytes, None).await?;
            let val = self.decode_or_raise(code, &raw)?;
            return Ok((val, t0.elapsed().as_secs_f64() * 1000.0));
        }

        match self.sessions.pick(&key).await {
            PickOutcome::Acquired(held) => {
                let (code, _, raw) = self
                    .upstream_post(&url, &body_bytes, Some(&held.auth))
                    .await?;
                if code == 200 {
                    let val: Value = serde_json::from_slice(&raw).map_err(|e| {
                        PayError::other(format!("upstream invalid json: {e}"), true, "")
                    })?;
                    self.sessions.record_success(&key, &held.auth).await;
                    drop(held);
                    return Ok((val, t0.elapsed().as_secs_f64() * 1000.0));
                }
                let text = String::from_utf8_lossy(&raw).to_string();
                let low = text.to_ascii_lowercase();
                if code == 402 {
                    if low.contains("session_capacity_reserved") {
                        let ch_name = held.ch.clone();
                        let auth_copy = held.auth.clone();
                        drop(held);
                        self.sessions.mark_reserved_busy(&key, &auth_copy).await;
                        return Err(PayError::transport(
                            format!("402 session_capacity_reserved (channel {ch_name} 暂忙)"),
                            text,
                        ));
                    }
                    let auth_copy = held.auth.clone();
                    drop(held);
                    let snippet: String = text.chars().take(120).collect();
                    self.sessions
                        .drop_entry(&key, &auth_copy, &format!("upstream 402: {snippet}"))
                        .await;
                    // 若仍拿到扩容名额才用 pay_bin 补开；否则转入外层重试（去拿/等待别的可用 session）
                    match self.sessions.pick(&key).await {
                        PickOutcome::Grow(_) => {
                            return self.open_via_pay_cli(path, &key, &body_bytes, account, t0).await;
                        }
                        PickOutcome::Acquired(held2) => {
                            let (c2, _, raw2) = self
                                .upstream_post(&url, &body_bytes, Some(&held2.auth))
                                .await?;
                            if c2 == 200 {
                                let val: Value = serde_json::from_slice(&raw2).map_err(|e| {
                                    PayError::other(format!("upstream invalid json: {e}"), true, "")
                                })?;
                                self.sessions.record_success(&key, &held2.auth).await;
                                drop(held2);
                                return Ok((val, t0.elapsed().as_secs_f64() * 1000.0));
                            }
                            let txt2 = String::from_utf8_lossy(&raw2).to_string();
                            let auth2 = held2.auth.clone();
                            drop(held2);
                            if c2 == 402 {
                                if txt2.to_ascii_lowercase().contains("session_capacity_reserved") {
                                    self.sessions.mark_reserved_busy(&key, &auth2).await;
                                } else {
                                    let sn2: String = txt2.chars().take(120).collect();
                                    self.sessions.drop_entry(&key, &auth2, &format!("upstream 402: {sn2}")).await;
                                }
                                return Err(PayError::transport(
                                    format!("402 session retry needed: {}", txt2.chars().take(120).collect::<String>()),
                                    txt2,
                                ));
                            }
                            let val = self.decode_or_raise(c2, &raw2)?;
                            return Ok((val, t0.elapsed().as_secs_f64() * 1000.0));
                        }
                        PickOutcome::Exhausted { retry_after_s, reason } => {
                            return Err(PayError::capacity(
                                format!("session_pool_exhausted: {reason} (retry_after={retry_after_s}s)"),
                                reason,
                            ));
                        }
                    }
                }
                drop(held);
                let val = self.decode_or_raise(code, &raw)?;
                Ok((val, t0.elapsed().as_secs_f64() * 1000.0))
            }
            PickOutcome::Grow(_permit) => {
                self.open_via_pay_cli(path, &key, &body_bytes, account, t0)
                    .await
            }
            PickOutcome::Exhausted { retry_after_s, reason } => Err(PayError::capacity(
                format!("session_pool_exhausted: {reason} (retry_after={retry_after_s}s)"),
                reason,
            )),
        }
    }

    pub async fn keepalive_tick(&self) {
        let due = self.sessions.due_for_keepalive().await;
        if due.is_empty() {
            return;
        }
        let probe = json!({ "content": { "parts": [{ "text": "k" }] } });
        let body = serde_json::to_vec(&probe).unwrap_or_default();
        for (key, entry) in due {
            let Ok(_guard) = Arc::clone(&entry.lock).try_lock_owned() else {
                continue;
            };
            let path = key
                .split_once(' ')
                .map(|x| x.1)
                .unwrap_or("/v1beta/models/gemini-embedding-2:embedContent");
            let url = format!("{}{}", self.upstream, path);
            match self.upstream_post(&url, &body, Some(&entry.auth)).await {
                Ok((200, _, _)) => {
                    self.sessions.record_success(&key, &entry.auth).await;
                    self.sessions
                        .stats
                        .sess_keepalive_ok
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok((402, _, raw)) => {
                    let txt = String::from_utf8_lossy(&raw).to_string();
                    if !txt.to_ascii_lowercase().contains("session_capacity_reserved") {
                        self.sessions
                            .drop_entry(&key, &entry.auth, "keepalive 402")
                            .await;
                        self.sessions
                            .stats
                            .sess_keepalive_drop
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                _ => {}
            }
        }
    }

    async fn upstream_post(
        &self,
        url: &str,
        body: &[u8],
        auth: Option<&str>,
    ) -> Result<(u16, Vec<String>, Vec<u8>), PayError> {
        self.stats_upstream_req.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .post(url)
            .header("Content-Type", "application/json")
            .header("User-Agent", "paygem-rs/0.2")
            .body(body.to_vec());
        if let Some(a) = auth {
            req = req.header("Authorization", a);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| PayError::transport(format!("upstream request failed: {e}"), e.to_string()))?;
        let status = resp.status().as_u16();
        let challenges: Vec<String> = resp
            .headers()
            .get_all("www-authenticate")
            .iter()
            .filter_map(|v| v.to_str().ok().map(str::to_string))
            .collect();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| PayError::transport(format!("read upstream body failed: {e}"), e.to_string()))?
            .to_vec();
        Ok((status, challenges, bytes))
    }

    fn decode_or_raise(&self, code: u16, raw: &[u8]) -> Result<Value, PayError> {
        let txt = String::from_utf8_lossy(raw).to_string();
        if code >= 400 {
            let msg = serde_json::from_slice::<Value>(raw)
                .ok()
                .and_then(|v| {
                    v.get("error").map(|e| {
                        e.get("message")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| e.to_string())
                    })
                })
                .unwrap_or_else(|| txt.chars().take(400).collect());
            let full = format!("{code} {msg}");
            let kind = classify_error(&full);
            return Err(PayError {
                message: format!("gateway error: {msg}"),
                kind,
                retryable: kind == ErrorKind::Transport,
                raw: full,
            });
        }
        serde_json::from_slice::<Value>(raw)
            .map_err(|e| PayError::other(format!("upstream invalid json: {e}"), true, txt))
    }

    async fn open_via_pay_cli(
        &self,
        path: &str,
        key: &str,
        body_bytes: &[u8],
        account: &str,
        t0: Instant,
    ) -> Result<(Value, f64), PayError> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| PayError::transport(format!("bind loopback failed: {e}"), e.to_string()))?;
        let port = listener
            .local_addr()
            .map_err(|e| PayError::transport(format!("local_addr failed: {e}"), e.to_string()))?
            .port();

        let captured_auth: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let stop_flag = Arc::new(tokio::sync::Notify::new());

        let http = self.http.clone();
        let upstream = self.upstream.clone();
        let mint = self.target_mint.clone();
        let mint_label = self.mint_label.clone();
        let cap_clone = Arc::clone(&captured_auth);
        let stop_clone = Arc::clone(&stop_flag);

        let srv_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_clone.notified() => break,
                    acc = listener.accept() => {
                        let Ok((sock, _)) = acc else { break };
                        let http_c = http.clone();
                        let up_c = upstream.clone();
                        let mint_c = mint.clone();
                        let label_c = mint_label.clone();
                        let cap_c = Arc::clone(&cap_clone);
                        tokio::spawn(async move {
                            let _ = handle_loopback_http(sock, http_c, up_c, mint_c, label_c, cap_c).await;
                        });
                    }
                }
            }
        });

        let local_url = format!("http://127.0.0.1:{port}{path}");
        let raw_body = String::from_utf8_lossy(body_bytes).to_string();

        let mut cmd = Command::new(&self.pay_bin);
        cmd.arg("fetch")
            .arg("--from")
            .arg(account)
            .arg("-X")
            .arg("POST")
            .arg(&local_url)
            .arg("--body")
            .arg(&raw_body)
            .arg("--content-type")
            .arg("application/json")
            .env("NO_COLOR", "1")
            .env("PAY_NO_TUI", "1")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true);
        if !self.rpc_url.trim().is_empty() {
            cmd.env("PAY_RPC_URL", &self.rpc_url);
            cmd.env("PAY_MAINNET_RPC_URL", &self.rpc_url);
        }

        let timeout = Duration::from_secs_f64(self.timeout_s.max(5.0));
        let out_res = tokio::time::timeout(timeout, cmd.output()).await;
        stop_flag.notify_waiters();
        srv_handle.abort();

        let output = match out_res {
            Ok(Ok(o)) => o,
            Ok(Err(e)) => {
                return Err(PayError::other(
                    format!("无法启动 pay 二进制 ({}): {e}", self.pay_bin),
                    false,
                    e.to_string(),
                ))
            }
            Err(_) => {
                return Err(PayError::transport(
                    format!("pay fetch 超时 {:.0}s", self.timeout_s),
                    "timeout",
                ))
            }
        };

        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let blob = if stdout.is_empty() { &stderr } else { &stdout };

        let payload = try_parse_json(blob).ok_or_else(|| {
            let msg: String = if !stderr.is_empty() {
                stderr.chars().take(400).collect()
            } else if !stdout.is_empty() {
                stdout.chars().take(400).collect()
            } else {
                format!("exit={:?}", output.status.code())
            };
            let kind = classify_error(&msg);
            PayError {
                message: format!("pay fetch 无 JSON 响应: {msg}"),
                kind,
                retryable: kind == ErrorKind::Transport,
                raw: msg,
            }
        })?;

        if let Some(err) = payload.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| err.to_string());
            let kind = classify_error(&msg);
            return Err(PayError {
                message: format!("payment/gateway error: {msg}"),
                kind,
                retryable: kind == ErrorKind::Transport,
                raw: msg,
            });
        }

        if let Some(auth) = captured_auth.lock().await.clone() {
            self.sessions.record_success(key, &auth).await;
        }
        Ok((payload, t0.elapsed().as_secs_f64() * 1000.0))
    }
}

async fn handle_loopback_http(
    sock: TcpStream,
    http: reqwest::Client,
    upstream: String,
    target_mint: String,
    mint_label: String,
    captured_auth: Arc<Mutex<Option<String>>>,
) -> anyhow::Result<()> {
    let (rd, mut wr) = sock.into_split();
    let mut reader = BufReader::new(rd);

    loop {
        let mut req_line = String::new();
        let n = reader.read_line(&mut req_line).await?;
        if n == 0 {
            break;
        }
        let mut parts = req_line.split_whitespace();
        let method = parts.next().unwrap_or("POST").to_string();
        let path = parts.next().unwrap_or("/").to_string();

        let mut content_len = 0usize;
        let mut auth_hdr: Option<String> = None;
        let mut fwd_hdrs: Vec<(String, String)> = Vec::new();
        let mut close_after = false;

        loop {
            let mut hline = String::new();
            let hn = reader.read_line(&mut hline).await?;
            if hn == 0 || hline == "\r\n" || hline == "\n" {
                break;
            }
            if let Some((k, v)) = hline.split_once(':') {
                let key = k.trim();
                let val = v.trim();
                let low = key.to_ascii_lowercase();
                if low == "content-length" {
                    content_len = val.parse().unwrap_or(0);
                } else if low == "authorization" {
                    auth_hdr = Some(val.to_string());
                    fwd_hdrs.push((key.to_string(), val.to_string()));
                } else if low == "connection" && val.eq_ignore_ascii_case("close") {
                    close_after = true;
                } else if !matches!(low.as_str(), "host" | "connection" | "transfer-encoding") {
                    fwd_hdrs.push((key.to_string(), val.to_string()));
                }
            }
        }

        let mut body = vec![0u8; content_len];
        if content_len > 0 {
            reader.read_exact(&mut body).await?;
        }

        let target_url = format!("{}{}", upstream, path);
        let m = reqwest::Method::from_bytes(method.as_bytes()).unwrap_or(reqwest::Method::POST);
        let mut rbuilder = http.request(m, &target_url).body(body);
        for (k, v) in &fwd_hdrs {
            rbuilder = rbuilder.header(k.as_str(), v.as_str());
        }
        let resp = rbuilder.send().await?;
        let status = resp.status();
        let code = status.as_u16();
        let reason = status.canonical_reason().unwrap_or("OK");

        let mut challenges: Vec<String> = resp
            .headers()
            .get_all("www-authenticate")
            .iter()
            .filter_map(|v| v.to_str().ok().map(str::to_string))
            .collect();

        let mut pass_hdrs: Vec<(String, String)> = Vec::new();
        for (k, v) in resp.headers() {
            let low = k.as_str().to_ascii_lowercase();
            if matches!(
                low.as_str(),
                "transfer-encoding" | "content-length" | "connection" | "www-authenticate" | "keep-alive"
            ) {
                continue;
            }
            if let Ok(vs) = v.to_str() {
                pass_hdrs.push((k.to_string(), vs.to_string()));
            }
        }
        let data = resp.bytes().await?;

        if code == 200 {
            if let Some(a) = auth_hdr {
                *captured_auth.lock().await = Some(a);
            }
        } else if code == 402 && !challenges.is_empty() {
            let kept = filter_challenges_for_mint(&challenges, &target_mint);
            if !kept.is_empty() {
                tracing::info!(
                    total = challenges.len(),
                    kept = kept.len(),
                    mint = %mint_label,
                    "402 challenge 过滤完成"
                );
                challenges = kept;
            }
        }

        let mut head = format!("HTTP/1.1 {code} {reason}\r\n");
        for (k, v) in pass_hdrs {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        for c in challenges {
            head.push_str(&format!("www-authenticate: {c}\r\n"));
        }
        head.push_str(&format!("Content-Length: {}\r\n", data.len()));
        if close_after {
            head.push_str("Connection: close\r\n");
        }
        head.push_str("\r\n");

        wr.write_all(head.as_bytes()).await?;
        wr.write_all(&data).await?;
        wr.flush().await?;

        if close_after {
            break;
        }
    }
    Ok(())
}

fn try_parse_json(text: &str) -> Option<Value> {
    let t = text.trim();
    if t.is_empty() {
        return None;
    }
    if let Ok(v) = serde_json::from_str::<Value>(t) {
        return Some(v);
    }
    let start = t.find('{')?;
    let end = t.rfind('}')?;
    if end > start {
        serde_json::from_str::<Value>(&t[start..=end]).ok()
    } else {
        None
    }
}
