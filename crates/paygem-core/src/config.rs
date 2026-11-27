//! 配置模型：全部时长、池规模、缓存内存预算与并发闸门均可配置，零硬编码时长。
//!
//! 优先级（与 Python 控制面完全对齐）：
//!   环境变量 `PAYGEM_*` > `paygem.json` > 默认值
//!
//! 关键安全不变量：
//! - `session_pool.max` 永远优先作为资金护栏（每条 session 押 0.25 USDT）
//! - 超过 `session_pool.ceil` 一律钳制并告警
//! - `ttl_s` / `jitter_s` / `keepalive_interval_s` 全外部可配，且支持错峰抖动防惊群

use serde::{Deserialize, Serialize};
use std::env;
use std::path::{Path, PathBuf};

pub const DEFAULT_GATEWAY: &str = "https://generativelanguage.google.gateway-402.com";
pub const DEFAULT_MODEL: &str = "gemini-embedding-2";
pub const EMBED_MODELS: &[&str] = &[
    "gemini-embedding-2",
    "gemini-embedding-2-preview",
    "gemini-embedding-001",
];
pub const ONLY_DIM: usize = 3072;
pub const MAX_RESPONSE_BYTES: usize = 1_000_000;
pub const BYTES_PER_DIM: f64 = 21.5;

pub const MINT_USDC: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub const MINT_USDT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";
pub const MINT_PYUSD: &str = "2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo";
pub const MINT_CASH: &str = "CASHx9KJUStyftLFWGvEVf59SGeG9sh5FfcnZMVPCASH";

pub fn resolve_mint(mint_or_alias: &str) -> (String, String) {
    let low = mint_or_alias.trim().to_ascii_lowercase();
    match low.as_str() {
        "usdc" => (MINT_USDC.to_string(), "USDC".to_string()),
        "usdt" | "" => (MINT_USDT.to_string(), "USDT".to_string()),
        "pyusd" => (MINT_PYUSD.to_string(), "PYUSD".to_string()),
        "cash" => (MINT_CASH.to_string(), "CASH".to_string()),
        _ => {
            let label = format!("{}…", mint_or_alias.chars().take(8).collect::<String>());
            (mint_or_alias.trim().to_string(), label)
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelConfig {
    pub name: String,
    pub account: Option<String>,
    pub max_concurrency: usize,
    pub rate_per_sec: f64,
    pub weight: f64,
}

impl Default for ChannelConfig {
    fn default() -> Self {
        Self {
            name: "paygem".to_string(),
            account: Some("paygem".to_string()),
            max_concurrency: 32,
            rate_per_sec: 25.0,
            weight: 1.0,
        }
    }
}

impl ChannelConfig {
    pub fn normalized(mut self) -> Self {
        if self.account.is_none() {
            self.account = Some(self.name.clone());
        }
        self.max_concurrency = self.max_concurrency.max(1);
        self.rate_per_sec = self.rate_per_sec.max(0.1);
        self.weight = self.weight.max(0.01);
        self
    }

    pub fn account_name(&self) -> &str {
        self.account.as_deref().unwrap_or(&self.name)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionPoolConfig {
    /// 基线 session 数（饱和时补齐到 min）
    pub min: usize,
    /// 上限 session 数（资金护栏：每条锁 0.25 USDT）
    pub max: usize,
    /// 硬安全天花板（防止配置多打一个 0 锁爆钱包）
    pub ceil: usize,
    /// 单条凭证本地 idle TTL（秒）。设 0 = 不主动过期，仅靠 402 自愈；
    /// 默认 280s（短于网关默认 300s 档），支持用户按需调长/调短。
    pub ttl_s: f64,
    /// 过期错峰抖动（秒），随机扣减 [0, jitter_s]，防冷清后全池同时过期惊群重开
    pub ttl_jitter_s: f64,
    /// 扩容连续失败后的退避时长（秒）
    pub grow_backoff_s: f64,
    /// 扩容放行后的观察窗口（秒）
    pub grow_settle_s: f64,
    /// 连续扩容失败多少次进入退避
    pub grow_max_fails: usize,
    /// 同时允许在途执行 `pay fetch` open 的最大并发数（防内存与链上并发爆炸）
    pub max_concurrent_open: usize,
    /// 池满且全忙时，请求在信号量/通道上的最大排队等待（秒，0=直接503）
    pub acquire_timeout_s: f64,
    /// 自动轻量保活周期（秒，0=禁用；>0 时仅对少于 min 的核心活跃 session 做保活，不消耗额外押金）
    pub keepalive_interval_s: f64,
    /// 自动保活最大只护持多少条（0 = 按 min）
    pub keepalive_target: usize,
    /// 凭证持久化落盘防抖间隔（秒）
    pub save_debounce_s: f64,
    /// 资金类快败保护窗口（秒，对应 PAYMENT_BLOCK_S）
    pub payment_block_s: f64,
    /// 通用故障连续失败熔断阈值
    pub fail_threshold: usize,
    /// 通用故障指数冷却基数与上限（秒）
    pub cooldown_base_s: f64,
    pub cooldown_max_s: f64,
}

impl Default for SessionPoolConfig {
    fn default() -> Self {
        Self {
            min: 4,
            max: 8,
            ceil: 64,
            ttl_s: 280.0,
            ttl_jitter_s: 20.0,
            grow_backoff_s: 60.0,
            grow_settle_s: 20.0,
            grow_max_fails: 2,
            max_concurrent_open: 4,
            acquire_timeout_s: 30.0,
            keepalive_interval_s: 0.0,
            keepalive_target: 0,
            save_debounce_s: 30.0,
            payment_block_s: 5.0,
            fail_threshold: 3,
            cooldown_base_s: 5.0,
            cooldown_max_s: 120.0,
        }
    }
}

impl SessionPoolConfig {
    pub fn sanitize(&mut self) {
        self.ceil = self.ceil.max(1);
        if self.min < 1 || self.max < 1 {
            self.min = 4.min(self.ceil);
            self.max = 8.min(self.ceil);
        }
        if self.max > self.ceil {
            self.max = self.ceil;
        }
        if self.max < self.min {
            // max 是资金护栏，矛盾时优先降 min
            self.min = self.max;
        }
        if !self.ttl_s.is_finite() || self.ttl_s < 0.0 {
            self.ttl_s = 280.0;
        }
        if !self.ttl_jitter_s.is_finite() || self.ttl_jitter_s < 0.0 {
            self.ttl_jitter_s = 0.0;
        }
        self.grow_backoff_s = self.grow_backoff_s.max(1.0);
        self.grow_settle_s = self.grow_settle_s.max(1.0);
        self.grow_max_fails = self.grow_max_fails.max(1);
        self.max_concurrent_open = self.max_concurrent_open.max(1);
        self.acquire_timeout_s = self.acquire_timeout_s.max(0.0);
        if !self.keepalive_interval_s.is_finite() || self.keepalive_interval_s < 0.0 {
            self.keepalive_interval_s = 0.0;
        }
        self.save_debounce_s = self.save_debounce_s.max(1.0);
        self.payment_block_s = self.payment_block_s.max(0.5);
        self.fail_threshold = self.fail_threshold.max(1);
        self.cooldown_base_s = self.cooldown_base_s.max(0.5);
        self.cooldown_max_s = self.cooldown_max_s.max(self.cooldown_base_s);
    }

    pub fn keepalive_count(&self) -> usize {
        if self.keepalive_target > 0 {
            self.keepalive_target.min(self.max)
        } else {
            self.min
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub gateway: String,
    pub upstream: String,
    pub mint: String,
    pub pay_bin: String,
    pub model: String,
    pub batch_size: usize,
    pub timeout_s: f64,
    pub upstream_timeout_s: f64,
    pub upstream_pool_idle_timeout_s: f64,
    pub upstream_pool_max_idle_per_host: usize,
    /// LRU 向量缓存最大条数（0 = 关闭缓存）
    pub cache_size: usize,
    /// 向量缓存硬内存预算（MB），超过按 LRU 淘汰（默认 16MB，保证整进程可压在几 MB~十余 MB）
    pub cache_max_mb: f64,
    pub host: String,
    pub port: u16,
    pub api_key: Option<String>,
    pub output_dimensionality: Option<usize>,
    pub channels: Vec<ChannelConfig>,
    pub rpc_url: String,
    pub max_inflight: usize,
    pub max_body_bytes: usize,
    pub dedup_inflight: bool,
    pub aggregate_enabled: bool,
    pub aggregate_linger_ms: f64,
    pub aggregate_max_batch: usize,
    pub aggregate_workers: usize,
    pub aggregate_queue_depth: usize,
    pub aggregate_min_batch: usize,
    pub aggregate_max_wait_ms: f64,
    pub transport: String,
    pub session_file: String,
    pub session_pool: SessionPoolConfig,
    /// 优雅停机排空等待上限（秒，SIGTERM 时等在飞请求自然返回）
    pub shutdown_grace_s: f64,
    /// 记录配置来源，用于 /__pool 观测
    #[serde(skip)]
    pub config_source: String,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            gateway: DEFAULT_GATEWAY.to_string(),
            upstream: DEFAULT_GATEWAY.to_string(),
            mint: "usdt".to_string(),
            pay_bin: default_pay_bin(),
            model: DEFAULT_MODEL.to_string(),
            batch_size: 15,
            timeout_s: 180.0,
            upstream_timeout_s: 90.0,
            upstream_pool_idle_timeout_s: 90.0,
            upstream_pool_max_idle_per_host: 64,
            cache_size: 2_000,
            cache_max_mb: 16.0,
            host: "127.0.0.1".to_string(),
            port: 8790,
            api_key: None,
            output_dimensionality: None,
            channels: Vec::new(),
            rpc_url: String::new(),
            max_inflight: 128,
            max_body_bytes: 8 * 1024 * 1024,
            dedup_inflight: true,
            aggregate_enabled: false,
            aggregate_linger_ms: 20.0,
            aggregate_max_batch: 15,
            aggregate_workers: 8,
            aggregate_queue_depth: 64,
            aggregate_min_batch: 1,
            aggregate_max_wait_ms: 0.0,
            transport: "auto".to_string(),
            session_file: default_session_file().to_string_lossy().to_string(),
            session_pool: SessionPoolConfig::default(),
            shutdown_grace_s: 10.0,
            config_source: "default".to_string(),
        }
    }
}

impl Settings {
    pub fn channel_cfgs(&self) -> Vec<ChannelConfig> {
        if self.channels.is_empty() {
            vec![ChannelConfig::default()]
        } else {
            self.channels.iter().cloned().map(ChannelConfig::normalized).collect()
        }
    }

    pub fn effective_upstream(&self) -> &str {
        if !self.upstream.trim().is_empty() && (self.mode_is_direct() || !is_local_url(&self.upstream)) {
            self.upstream.trim_end_matches('/')
        } else if !self.gateway.trim().is_empty() && (self.mode_is_direct() || !is_local_url(&self.gateway)) {
            self.gateway.trim_end_matches('/')
        } else {
            DEFAULT_GATEWAY
        }
    }

    pub fn mode_is_direct(&self) -> bool {
        self.transport.eq_ignore_ascii_case("direct")
    }

    pub fn cache_budget_bytes(&self) -> usize {
        if self.cache_max_mb <= 0.0 || !self.cache_max_mb.is_finite() {
            0
        } else {
            (self.cache_max_mb * 1024.0 * 1024.0) as usize
        }
    }
}

pub fn is_local_url(raw: &str) -> bool {
    if let Ok(u) = url::Url::parse(raw) {
        if let Some(h) = u.host_str() {
            let low = h.to_ascii_lowercase();
            return matches!(low.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]");
        }
    }
    false
}

pub fn default_pay_bin() -> String {
    if let Ok(exe) = env::current_exe() {
        for anc in exe.ancestors() {
            let cand = anc.join("bin").join("pay");
            if cand.is_file() {
                return cand.to_string_lossy().to_string();
            }
        }
    }
    let cwd_bin = Path::new("bin").join("pay");
    if cwd_bin.is_file() {
        return cwd_bin.to_string_lossy().to_string();
    }
    "pay".to_string()
}

pub fn default_session_file() -> PathBuf {
    if let Ok(v) = env::var("PAYGEM_SESSION_FILE") {
        if !v.trim().is_empty() {
            return PathBuf::from(v);
        }
    }
    let sys_dir = Path::new("/var/lib/paygem");
    if std::fs::create_dir_all(sys_dir).is_ok() {
        let probe = sys_dir.join(".wprobe");
        if std::fs::write(&probe, b"").is_ok() {
            let _ = std::fs::remove_file(&probe);
            return sys_dir.join("session-cache.json");
        }
    }
    let state_base = env::var("XDG_STATE_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let home = env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
            PathBuf::from(home).join(".local").join("state")
        });
    state_base.join("paygem").join("session-cache.json")
}

pub fn resolve_config_path(explicit: Option<&Path>) -> PathBuf {
    if let Some(p) = explicit {
        return p.to_path_buf();
    }
    if let Ok(v) = env::var("PAYGEM_CONFIG") {
        if !v.trim().is_empty() {
            return PathBuf::from(v);
        }
    }
    let cwd_cfg = PathBuf::from("paygem.json");
    if cwd_cfg.is_file() {
        return cwd_cfg;
    }
    if let Ok(exe) = env::current_exe() {
        for anc in exe.ancestors() {
            let cand = anc.join("paygem.json");
            if cand.is_file() {
                return cand;
            }
        }
    }
    let home = env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    PathBuf::from(home)
        .join(".config")
        .join("paygem")
        .join("paygem.json")
}

fn env_nonempty(key: &str) -> Option<String> {
    env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn env_bool(key: &str) -> Option<bool> {
    env_nonempty(key).map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
}

pub fn load_settings(explicit: Option<&Path>) -> anyhow::Result<Settings> {
    let path = resolve_config_path(explicit);
    let mut s = Settings::default();
    let mut src = "default".to_string();

    if path.is_file() {
        let raw_txt = std::fs::read_to_string(&path)?;
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw_txt) {
            if let Ok(parsed) = serde_json::from_value::<Settings>(v.clone()) {
                s = parsed;
            } else if let Some(obj) = v.as_object() {
                // 逐字段宽松合并，防止个别非法字段把整份配置炸掉
                if let Some(sp) = obj.get("session_pool") {
                    if let Ok(p) = serde_json::from_value::<SessionPoolConfig>(sp.clone()) {
                        s.session_pool = p;
                    }
                }
            }
            src = format!("{}:session_pool", path.display());
        }
    }

    // 环境变量覆盖（与 Python 控制面完全对称）
    if let Some(v) = env_nonempty("PAYGEM_GATEWAY") {
        s.gateway = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_UPSTREAM") {
        s.upstream = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_MINT") {
        s.mint = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_PAY_BIN") {
        s.pay_bin = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_MODEL") {
        s.model = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_BATCH_SIZE").and_then(|x| x.parse().ok()) {
        s.batch_size = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_TIMEOUT_S").and_then(|x| x.parse().ok()) {
        s.timeout_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_UPSTREAM_TIMEOUT_S").and_then(|x| x.parse().ok()) {
        s.upstream_timeout_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_UPSTREAM_POOL_IDLE_TIMEOUT_S").and_then(|x| x.parse().ok()) {
        s.upstream_pool_idle_timeout_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_CACHE_SIZE").and_then(|x| x.parse().ok()) {
        s.cache_size = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_CACHE_MAX_MB").and_then(|x| x.parse().ok()) {
        s.cache_max_mb = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_HOST") {
        s.host = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_PORT").and_then(|x| x.parse().ok()) {
        s.port = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_API_KEY") {
        s.api_key = Some(v);
    }
    if let Some(v) = env_nonempty("PAYGEM_CHANNELS") {
        let chs: Vec<ChannelConfig> = v
            .split(',')
            .map(str::trim)
            .filter(|x| !x.is_empty())
            .map(|n| ChannelConfig {
                name: n.to_string(),
                account: Some(n.to_string()),
                ..ChannelConfig::default()
            })
            .collect();
        if !chs.is_empty() {
            s.channels = chs;
        }
    }
    if let Some(v) = env_nonempty("PAYGEM_RPC_URL") {
        s.rpc_url = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_MAX_INFLIGHT").and_then(|x| x.parse().ok()) {
        s.max_inflight = v;
    }
    if let Some(v) = env_bool("PAYGEM_DEDUP") {
        s.dedup_inflight = v;
    }
    if let Some(v) = env_bool("PAYGEM_AGGREGATE") {
        s.aggregate_enabled = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_AGGREGATE_LINGER_MS").and_then(|x| x.parse().ok()) {
        s.aggregate_linger_ms = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_AGGREGATE_MAX_BATCH").and_then(|x| x.parse().ok()) {
        s.aggregate_max_batch = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_AGGREGATE_WORKERS").and_then(|x| x.parse().ok()) {
        s.aggregate_workers = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_AGGREGATE_QUEUE_DEPTH").and_then(|x| x.parse().ok()) {
        s.aggregate_queue_depth = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_AGGREGATE_MIN_BATCH").and_then(|x| x.parse().ok()) {
        s.aggregate_min_batch = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_AGGREGATE_MAX_WAIT_MS").and_then(|x| x.parse().ok()) {
        s.aggregate_max_wait_ms = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_TRANSPORT") {
        s.transport = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_FILE") {
        s.session_file = v;
    }

    // SessionPoolConfig 细粒度 env 覆盖（全部时长均不硬编码）
    let mut env_pool_override = false;
    if let Some(v) = env_nonempty("PAYGEM_SESSION_POOL_CEIL").and_then(|x| x.parse().ok()) {
        s.session_pool.ceil = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_POOL_MIN").and_then(|x| x.parse().ok()) {
        s.session_pool.min = v;
        env_pool_override = true;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_POOL_MAX").and_then(|x| x.parse().ok()) {
        s.session_pool.max = v;
        env_pool_override = true;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_TTL_S").and_then(|x| x.parse().ok()) {
        s.session_pool.ttl_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_TTL_JITTER_S").and_then(|x| x.parse().ok()) {
        s.session_pool.ttl_jitter_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_GROW_BACKOFF_S").and_then(|x| x.parse().ok()) {
        s.session_pool.grow_backoff_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_GROW_SETTLE_S").and_then(|x| x.parse().ok()) {
        s.session_pool.grow_settle_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_GROW_MAX_FAILS").and_then(|x| x.parse().ok()) {
        s.session_pool.grow_max_fails = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_MAX_CONCURRENT_OPEN").and_then(|x| x.parse().ok()) {
        s.session_pool.max_concurrent_open = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_ACQUIRE_TIMEOUT_S").and_then(|x| x.parse().ok()) {
        s.session_pool.acquire_timeout_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_KEEPALIVE_S").and_then(|x| x.parse().ok()) {
        s.session_pool.keepalive_interval_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SESSION_KEEPALIVE_TARGET").and_then(|x| x.parse().ok()) {
        s.session_pool.keepalive_target = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_PAYMENT_BLOCK_S").and_then(|x| x.parse().ok()) {
        s.session_pool.payment_block_s = v;
    }
    if let Some(v) = env_nonempty("PAYGEM_SHUTDOWN_GRACE_S").and_then(|x| x.parse().ok()) {
        s.shutdown_grace_s = v;
    }
    s.shutdown_grace_s = s.shutdown_grace_s.max(0.5);

    if !EMBED_MODELS.contains(&s.model.as_str()) {
        s.model = DEFAULT_MODEL.to_string();
    }
    if let Some(dim) = s.output_dimensionality {
        if dim != ONLY_DIM {
            anyhow::bail!("只支持 {ONLY_DIM} 维，收到 {dim}；其它维度已禁用");
        }
    }
    s.session_pool.sanitize();
    s.config_source = if env_pool_override { "env".to_string() } else { src };
    s.max_inflight = s.max_inflight.max(1);
    s.batch_size = s.batch_size.max(1);
    s.aggregate_max_batch = s.aggregate_max_batch.max(1);
    s.aggregate_workers = s.aggregate_workers.max(1);
    s.aggregate_queue_depth = s.aggregate_queue_depth.max(1);
    s.aggregate_min_batch = s.aggregate_min_batch.max(1);
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_is_cost_guardrail_over_min() {
        let mut p = SessionPoolConfig {
            min: 20,
            max: 5,
            ceil: 64,
            ..Default::default()
        };
        p.sanitize();
        assert_eq!(p.min, 5);
        assert_eq!(p.max, 5);
    }

    #[test]
    fn ceil_clamps_excessive_max() {
        let mut p = SessionPoolConfig {
            min: 4,
            max: 999,
            ceil: 16,
            ..Default::default()
        };
        p.sanitize();
        assert_eq!(p.max, 16);
    }

    #[test]
    fn zero_or_negative_ttl_falls_back_cleanly() {
        let mut p = SessionPoolConfig {
            ttl_s: 0.0,
            ..Default::default()
        };
        p.sanitize();
        assert_eq!(p.ttl_s, 0.0); // 0 = 不主动过期，由 402 自愈

        let mut p2 = SessionPoolConfig {
            ttl_s: -5.0,
            ..Default::default()
        };
        p2.sanitize();
        assert_eq!(p2.ttl_s, 280.0);
    }

    #[test]
    fn default_max_inflight_is_high_enough_for_newapi() {
        let s = Settings::default();
        assert!(s.max_inflight >= 128);
        assert!(!s.aggregate_enabled);
    }
}
