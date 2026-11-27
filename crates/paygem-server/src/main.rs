//! `paygem-rs` 原生双协议 HTTP 网关与运维 CLI。
//!
//! 端点完全对齐 `paygem/server.py`（可无缝替换）：
//! - OpenAI: `POST /v1/embeddings`, `GET /v1/models`
//! - Gemini 原生: `POST /v1beta/models/:model_action` (`:embedContent`, `:batchEmbedContents`, `:countTokens`),
//!   `GET /v1beta/models`, `GET /v1beta/models/:model`, `GET /openapi.json`, `GET /v1beta/openapi.json`
//! - 运维: `GET /healthz` (`/health`), `GET /__pool`, `GET /metrics` (`/stats`)
//!
//! 工程特性（学自 vcptoolbox 并发范式）：
//! - 零硬编码时长：TTL、错峰抖动、保活周期、排队超时、攒批窗、连接池空闲、优雅停机等待全从配置/ENV 注入
//! - `TaskLifecycle` 原子并发闸门 + 平滑停机排空（SIGTERM/SIGINT）
//! - `SIGHUP` 热重载 `session_pool` / `ttl_s` / `max_inflight`（不丢在飞 session）
//! - 可选轻量后台保活协程（`keepalive_interval_s > 0` 时定期续期核心条目，防 300s 闲置回收）

use axum::{
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use clap::{Parser, Subcommand};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

use paygem_core::client::EmbeddingClient;
use paygem_core::config::{
    load_settings, resolve_config_path, SessionPoolConfig, Settings, DEFAULT_MODEL, EMBED_MODELS,
};
use paygem_core::gemini::{
    check_dim, count_tokens_response, discovery_doc, gemini_error, models_list_payload,
    normalize_model, parse_batch_embed_reqs, parse_embed_content_req,
};
use paygem_core::lifecycle::{AdmitReject, TaskLifecycle};
use paygem_core::session::ErrorKind;
use paygem_core::transport::PayError;

#[derive(Parser)]
#[command(name = "paygem-rs", version, about = "paygem 原生高并发 Rust 网关与工具集")]
struct Cli {
    /// 配置文件路径（默认 $PAYGEM_CONFIG -> ./paygem.json）
    #[arg(long, global = true, env = "PAYGEM_CONFIG")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    cmd: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 启动双协议 HTTP 服务（OpenAI + Gemini 原生 + 内置 USDT 402 session 池）
    Serve {
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        pay_bin: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        mint: Option<String>,
        #[arg(long)]
        upstream: Option<String>,
        #[arg(long)]
        pool_min: Option<usize>,
        #[arg(long)]
        pool_max: Option<usize>,
        #[arg(long)]
        ttl_s: Option<f64>,
        #[arg(long)]
        ttl_jitter_s: Option<f64>,
        #[arg(long)]
        keepalive_interval_s: Option<f64>,
        #[arg(long)]
        max_inflight: Option<usize>,
        #[arg(long)]
        cache_max_mb: Option<f64>,
        #[arg(long)]
        no_agg: bool,
        #[arg(long)]
        quiet: bool,
    },
    /// 打印当前生效的完整配置 JSON（含所有可调时长与安全护栏）
    Config,
    /// 测试单条或批量文本的 3072 维向量计算
    Embed {
        texts: Vec<String>,
        #[arg(long, default_value = DEFAULT_MODEL)]
        model: String,
    },
}

struct AppState {
    settings: RwLock<Settings>,
    client: Arc<EmbeddingClient>,
    lifecycle: Arc<TaskLifecycle>,
    config_path: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let base_settings = load_settings(cli.config.as_deref())?;

    match cli.cmd {
        Commands::Config => {
            println!("{}", serde_json::to_string_pretty(&base_settings)?);
            Ok(())
        }
        Commands::Embed { texts, model } => {
            init_tracing(false);
            let client = EmbeddingClient::new(base_settings)?;
            client.core.transport.sessions.load_from_disk().await;
            let res = client
                .embed(texts, Some(&model), None, None, None)
                .await
                .map_err(|e| anyhow::anyhow!(e.message))?;
            println!("{}", serde_json::to_string_pretty(&res.as_openai(Some(&model)))?);
            Ok(())
        }
        Commands::Serve {
            host,
            port,
            pay_bin,
            api_key,
            mint,
            upstream,
            pool_min,
            pool_max,
            ttl_s,
            ttl_jitter_s,
            keepalive_interval_s,
            max_inflight,
            cache_max_mb,
            no_agg,
            quiet,
        } => {
            let mut s = base_settings;
            if let Some(h) = host {
                s.host = h;
            }
            if let Some(p) = port {
                s.port = p;
            }
            if let Some(pb) = pay_bin {
                s.pay_bin = pb;
            }
            if let Some(ak) = api_key {
                s.api_key = Some(ak);
            }
            if let Some(m) = mint {
                s.mint = m;
            }
            if let Some(u) = upstream {
                s.upstream = u;
            }
            if let Some(v) = ttl_s {
                s.session_pool.ttl_s = v;
            }
            if let Some(v) = ttl_jitter_s {
                s.session_pool.ttl_jitter_s = v;
            }
            if let Some(v) = keepalive_interval_s {
                s.session_pool.keepalive_interval_s = v;
            }
            if let Some(v) = max_inflight {
                s.max_inflight = v.max(1);
            }
            if let Some(v) = cache_max_mb {
                s.cache_max_mb = v.max(0.0);
            }
            if no_agg {
                s.aggregate_enabled = false;
            }
            if pool_min.is_some() || pool_max.is_some() {
                let mut tmp: SessionPoolConfig = s.session_pool.clone();
                if let Some(mn) = pool_min {
                    tmp.min = mn;
                }
                if let Some(mx) = pool_max {
                    tmp.max = mx;
                }
                tmp.sanitize();
                s.session_pool = tmp;
                s.config_source = "CLI".to_string();
            } else {
                s.session_pool.sanitize();
            }

            init_tracing(quiet);
            run_server(s, cli.config).await
        }
    }
}

fn init_tracing(quiet: bool) {
    let level = if quiet { "warn" } else { "info" };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(format!("paygem={level},paygem_core={level}")));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .try_init();
}

async fn run_server(settings: Settings, config_path: Option<PathBuf>) -> anyhow::Result<()> {
    let addr: SocketAddr = format!("{}:{}", settings.host, settings.port).parse()?;
    let client = EmbeddingClient::new(settings.clone())?;
    client.core.transport.sessions.load_from_disk().await;

    let lifecycle = TaskLifecycle::new(settings.max_inflight);
    let state = Arc::new(AppState {
        settings: RwLock::new(settings.clone()),
        client: Arc::clone(&client),
        lifecycle: Arc::clone(&lifecycle),
        config_path: config_path.clone(),
    });

    // 后台可选保活协程（keepalive_interval_s = 0 时仅低频休眠待命，支持 SIGHUP 后动态开启）
    {
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let interval = {
                    let s = st.settings.read().await;
                    s.session_pool.keepalive_interval_s
                };
                let sleep_s = if interval > 0.0 {
                    (interval / 3.0).clamp(5.0, 60.0)
                } else {
                    15.0
                };
                tokio::time::sleep(Duration::from_secs_f64(sleep_s)).await;
                if st.lifecycle.is_closed() {
                    break;
                }
                if interval > 0.0 {
                    st.client.core.transport.keepalive_tick().await;
                }
            }
        });
    }

    // SIGHUP 热重载配置（不丢弃现有 session，动态更新 pool/ttl/jitter/keepalive/max_inflight）
    #[cfg(unix)]
    {
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) else {
                return;
            };
            while sig.recv().await.is_some() {
                let path = resolve_config_path(st.config_path.as_deref());
                let Ok(new_s) = load_settings(Some(&path)) else {
                    tracing::warn!(path = %path.display(), "SIGHUP 重载配置失败，沿用现有配置");
                    continue;
                };
                st.client
                    .core
                    .transport
                    .sessions
                    .reload_config(new_s.session_pool.clone(), new_s.config_source.clone())
                    .await;
                st.lifecycle.set_max_inflight(new_s.max_inflight);
                *st.settings.write().await = new_s;
            }
        });
    }

    let app = Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/health", get(handle_healthz))
        .route("/__pool", get(handle_pool))
        .route("/metrics", get(handle_metrics))
        .route("/stats", get(handle_metrics))
        .route("/v1/models", get(handle_openai_models))
        .route("/v1/embeddings", post(handle_openai_embeddings))
        .route("/openapi.json", get(handle_openapi))
        .route("/v1beta/openapi.json", get(handle_openapi))
        .route("/v1beta/models", get(handle_gemini_models))
        .route("/v1beta/models/{model_or_action}", get(handle_gemini_get_model).post(handle_gemini_post))
        .with_state(Arc::clone(&state));

    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    println!(
        "[paygem-rs] listening on http://{} | upstream={} | pool=min:{} max:{} ceil:{} ttl_s={} jitter_s={} keepalive_s={} ({})",
        local,
        settings.effective_upstream(),
        settings.session_pool.min,
        settings.session_pool.max,
        settings.session_pool.ceil,
        settings.session_pool.ttl_s,
        settings.session_pool.ttl_jitter_s,
        settings.session_pool.keepalive_interval_s,
        settings.config_source,
    );

    let drain_s = settings.shutdown_grace_s.max(0.5);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    let drained = lifecycle.close_and_wait(Duration::from_secs_f64(drain_s)).await;
    client.core.transport.sessions.save_to_disk_debounced(true).await;
    tracing::info!(drained, "paygem-rs gracefully stopped");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            let _ = sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
}
fn check_auth(expected: Option<&str>, headers: &HeaderMap, query: &HashMap<String, String>) -> bool {
    let Some(expected) = expected.filter(|s| !s.is_empty()) else {
        return true;
    };
    if let Some(v) = headers.get("authorization").and_then(|v| v.to_str().ok()) {
        if v == format!("Bearer {expected}") {
            return true;
        }
    }
    if let Some(v) = headers.get("x-goog-api-key").and_then(|v| v.to_str().ok()) {
        if v == expected {
            return true;
        }
    }
    query.get("key").is_some_and(|k| k == expected)
}

async fn handle_healthz(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let pool = st.client.core.pool.snapshot().await;
    let sessions = st.client.core.transport.sessions.snapshot().await;
    Json(json!({
        "ok": true,
        "service": "paygem-rs",
        "active_requests": st.lifecycle.active_count(),
        "pool": pool,
        "sessions": {
            "verdict": sessions["verdict"],
            "pool_min": sessions["pool_min"],
            "pool_max": sessions["pool_max"],
            "ttl_s": sessions["ttl_s"],
        }
    }))
}

async fn handle_pool(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = st.client.core.transport.sessions.snapshot().await;
    Json(snap)
}

async fn handle_metrics(State(st): State<Arc<AppState>>) -> impl IntoResponse {
    let mut stats = st.client.stats_json().await;
    stats["active_requests"] = json!(st.lifecycle.active_count());
    Json(stats)
}

async fn handle_openai_models() -> impl IntoResponse {
    let data: Vec<Value> = EMBED_MODELS
        .iter()
        .map(|m| json!({"id": m, "object": "model", "owned_by": "google", "type": "embedding"}))
        .collect();
    Json(json!({"object": "list", "data": data}))
}

async fn handle_openapi(State(st): State<Arc<AppState>>, headers: HeaderMap) -> impl IntoResponse {
    let s = st.settings.read().await;
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or("http");
    let fallback_host = format!("{}:{}", s.host, s.port);
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get("host"))
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or(&fallback_host);
    let root = format!("{proto}://{host}");
    Json(discovery_doc(&root))
}

async fn handle_gemini_models() -> impl IntoResponse {
    Json(models_list_payload(EMBED_MODELS))
}

async fn handle_gemini_get_model(AxumPath(raw): AxumPath<String>) -> Response {
    let name = normalize_model(&raw);
    if !EMBED_MODELS.contains(&name.as_str()) {
        return (
            StatusCode::NOT_FOUND,
            Json(gemini_error(
                404,
                &format!(
                    "models/{name} is not found for API version v1beta. Call GET /v1beta/models to list available models."
                ),
                "NOT_FOUND",
            )),
        )
            .into_response();
    }
    let payload = models_list_payload(&[name.as_str()]);
    Json(payload["models"][0].clone()).into_response()
}

fn map_pay_error(err: &PayError) -> (StatusCode, Value, Option<(&'static str, &'static str)>) {
    let raw = &err.message;
    let low = raw.to_ascii_lowercase();
    match err.kind {
        ErrorKind::Payment => {
            let hint = if raw.contains("58") || low.contains("invalidpayertokenaccount") {
                "pay CLI 选了 USDC 但账户里只有 USDT（Custom:58）。请确认 paygem-rs 已启用内置 USDT 过滤（--mint usdt）。"
            } else {
                "pay 账户 USDT 余额/押金不足（每条 session 押 0.25 USDT）。充值后自动恢复，无需重启。"
            };
            (
                StatusCode::PAYMENT_REQUIRED,
                json!({
                    "code": 402,
                    "type": "payment_required",
                    "status": "FAILED_PRECONDITION",
                    "message": format!("{} | paygem: {hint}", raw.chars().take(400).collect::<String>()),
                    "hint": hint,
                }),
                Some(("Retry-After", "5")),
            )
        }
        ErrorKind::Capacity => {
            let hint = "session 池正在扩容或退避中，请按 Retry-After 稍后重试；可查 GET /__pool 看池状态。";
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({
                    "code": 503,
                    "type": "capacity_exhausted",
                    "status": "UNAVAILABLE",
                    "message": format!("{} | paygem: {hint}", raw.chars().take(400).collect::<String>()),
                    "hint": hint,
                }),
                Some(("Retry-After", "5")),
            )
        }
        _ if low.contains("超时") || low.contains("timeout") || low.contains("timed out") => {
            let hint = "上游或 pay 子进程超时；请稍后重试。";
            (
                StatusCode::GATEWAY_TIMEOUT,
                json!({
                    "code": 504,
                    "type": "upstream_timeout",
                    "status": "DEADLINE_EXCEEDED",
                    "message": format!("{} | paygem: {hint}", raw.chars().take(400).collect::<String>()),
                    "hint": hint,
                }),
                Some(("Retry-After", "2")),
            )
        }
        _ => (
            StatusCode::BAD_GATEWAY,
            json!({
                "code": 502,
                "type": "upstream_error",
                "status": "UNAVAILABLE",
                "message": raw.chars().take(500).collect::<String>(),
                "hint": "",
            }),
            None,
        ),
    }
}

async fn handle_openai_embeddings(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let _admit = match st.lifecycle.try_admit() {
        Ok(a) => a,
        Err(AdmitReject::Overloaded) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(http::header::RETRY_AFTER, HeaderValue::from_static("1"))],
                Json(json!({"error": {"message": "server busy: max_inflight reached", "type": "overloaded"}})),
            )
                .into_response();
        }
        Err(AdmitReject::ShuttingDown) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": {"message": "server shutting down", "type": "shutting_down"}})),
            )
                .into_response();
        }
    };

    let settings = st.settings.read().await.clone();
    if !check_auth(settings.api_key.as_deref(), &headers, &query) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"message": "invalid api key", "type": "unauthorized"}})),
        )
            .into_response();
    }

    let Ok(Json(val)) = body else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "invalid JSON body", "type": "invalid_request"}})),
        )
            .into_response();
    };

    let texts: Vec<String> = match val.get("input") {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(arr)) if arr.iter().all(Value::is_string) => {
            arr.iter().filter_map(Value::as_str).map(str::to_string).collect()
        }
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"message": "input 必须是字符串或字符串数组", "type": "invalid_request"}})),
            )
                .into_response();
        }
    };
    if texts.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": {"message": "input 不能为空", "type": "invalid_request"}})),
        )
            .into_response();
    }

    let req_model = val
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(&settings.model);
    let model = if EMBED_MODELS.contains(&req_model) {
        req_model.to_string()
    } else {
        settings.model.clone()
    };

    let raw_dim = val
        .get("dimensions")
        .or_else(|| val.get("outputDimensionality"))
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let dim = match check_dim(raw_dim) {
        Ok(d) => d,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": {"message": e.to_string(), "type": "invalid_request"}})),
            )
                .into_response();
        }
    };

    match st
        .client
        .embed(texts, Some(&model), Some(dim), None, None)
        .await
    {
        Ok(res) => Json(res.as_openai(Some(&model))).into_response(),
        Err(err) => {
            let (code, info, hdr) = map_pay_error(&err);
            let mut body = json!({
                "error": {
                    "message": info["message"],
                    "type": info["type"],
                }
            });
            if !info["hint"].as_str().unwrap_or("").is_empty() {
                body["error"]["hint"] = info["hint"].clone();
            }
            let mut resp = (code, Json(body)).into_response();
            if let Some((hk, hv)) = hdr {
                resp.headers_mut()
                    .insert(hk, HeaderValue::from_static(hv));
            }
            resp
        }
    }
}

async fn handle_gemini_post(
    State(st): State<Arc<AppState>>,
    AxumPath(model_or_action): AxumPath<String>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    body: Result<Json<Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some((raw_model, method)) = model_or_action.split_once(':') else {
        return (
            StatusCode::NOT_FOUND,
            Json(gemini_error(404, &format!("unknown path {model_or_action}"), "NOT_FOUND")),
        )
            .into_response();
    };
    if !matches!(method, "embedContent" | "batchEmbedContents" | "countTokens") {
        return (
            StatusCode::NOT_FOUND,
            Json(gemini_error(404, &format!("unsupported method {method}"), "NOT_FOUND")),
        )
            .into_response();
    }

    let _admit = match st.lifecycle.try_admit() {
        Ok(a) => a,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(http::header::RETRY_AFTER, HeaderValue::from_static("1"))],
                Json(gemini_error(
                    503,
                    "The service is currently overloaded. Please retry.",
                    "UNAVAILABLE",
                )),
            )
                .into_response();
        }
    };

    let settings = st.settings.read().await.clone();
    if !check_auth(settings.api_key.as_deref(), &headers, &query) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(gemini_error(
                401,
                "API key not valid. Please pass a valid API key.",
                "UNAUTHENTICATED",
            )),
        )
            .into_response();
    }

    let model = normalize_model(raw_model);
    if !EMBED_MODELS.contains(&model.as_str()) {
        return (
            StatusCode::NOT_FOUND,
            Json(gemini_error(
                404,
                &format!(
                    "models/{model} is not found for API version v1beta, or is not supported for {method}. Call GET /v1beta/models to list available models."
                ),
                "NOT_FOUND",
            )),
        )
            .into_response();
    }

    let Ok(Json(val)) = body else {
        return (
            StatusCode::BAD_REQUEST,
            Json(gemini_error(
                400,
                "Invalid JSON payload received. Unable to parse request body.",
                "INVALID_ARGUMENT",
            )),
        )
            .into_response();
    };

    if method == "countTokens" {
        let mut texts = Vec::new();
        if let Some(contents) = val.get("contents").and_then(Value::as_array) {
            for c in contents {
                if let Some(parts) = c.get("parts").and_then(Value::as_array) {
                    for p in parts {
                        if let Some(t) = p.get("text").and_then(Value::as_str) {
                            texts.push(t);
                        }
                    }
                }
            }
        }
        return Json(count_tokens_response(&texts.join("\n"))).into_response();
    }

    if method == "embedContent" {
        let req = match parse_embed_content_req(&val) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(gemini_error(400, &e.to_string(), "INVALID_ARGUMENT")),
                )
                    .into_response();
            }
        };
        return match st
            .client
            .embed(
                vec![req.text],
                Some(&model),
                Some(req.dim),
                req.task_type.as_deref(),
                req.title.as_deref(),
            )
            .await
        {
            Ok(res) => Json(res.as_gemini_single()).into_response(),
            Err(err) => {
                let (code, info, hdr) = map_pay_error(&err);
                let mut resp = (
                    code,
                    Json(gemini_error(
                        code.as_u16(),
                        info["message"].as_str().unwrap_or(&err.message),
                        info["status"].as_str().unwrap_or("UNAVAILABLE"),
                    )),
                )
                    .into_response();
                if let Some((hk, hv)) = hdr {
                    resp.headers_mut()
                        .insert(hk, HeaderValue::from_static(hv));
                }
                resp
            }
        };
    }

    // batchEmbedContents（若含多组 taskType/title，并发执行后按原序合并）
    let reqs = match parse_batch_embed_reqs(&val) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(gemini_error(400, &e.to_string(), "INVALID_ARGUMENT")),
            )
                .into_response();
        }
    };
    let total = reqs.len();
    let mut groups: HashMap<(Option<String>, Option<String>, usize), Vec<usize>> = HashMap::new();
    for (i, r) in reqs.iter().enumerate() {
        groups
            .entry((r.task_type.clone(), r.title.clone(), r.dim))
            .or_default()
            .push(i);
    }

    let mut vectors: Vec<Vec<f32>> = vec![Vec::new(); total];
    let group_list: Vec<((Option<String>, Option<String>, usize), Vec<usize>)> =
        groups.into_iter().collect();
    let mut set = tokio::task::JoinSet::new();
    for (gi, ((tt, title, dim), idxs)) in group_list.iter().enumerate() {
        let sub_texts: Vec<String> = idxs.iter().map(|&i| reqs[i].text.clone()).collect();
        let client = Arc::clone(&st.client);
        let m = model.clone();
        let tt = tt.clone();
        let title = title.clone();
        let dim = *dim;
        set.spawn(async move {
            let res = client
                .embed(sub_texts, Some(&m), Some(dim), tt.as_deref(), title.as_deref())
                .await;
            (gi, res)
        });
    }
    let mut ordered: Vec<Option<Result<paygem_core::gemini::EmbeddingResult, PayError>>> =
        vec![None; group_list.len()];
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((gi, res)) => ordered[gi] = Some(res),
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(gemini_error(500, &format!("batch task failed: {e}"), "INTERNAL")),
                )
                    .into_response();
            }
        }
    }
    for ((_, idxs), res_opt) in group_list.into_iter().zip(ordered.into_iter()) {
        let res = match res_opt {
            Some(r) => r,
            None => continue,
        };
        match res {
            Ok(res) => {
                for (j, &orig_i) in idxs.iter().enumerate() {
                    if let Some(v) = res.vectors.get(j) {
                        vectors[orig_i] = v.clone();
                    }
                }
            }
            Err(err) => {
                let (code, info, hdr) = map_pay_error(&err);
                let mut resp = (
                    code,
                    Json(gemini_error(
                        code.as_u16(),
                        info["message"].as_str().unwrap_or(&err.message),
                        info["status"].as_str().unwrap_or("UNAVAILABLE"),
                    )),
                )
                    .into_response();
                if let Some((hk, hv)) = hdr {
                    resp.headers_mut()
                        .insert(hk, HeaderValue::from_static(hv));
                }
                return resp;
            }
        }
    }
    let out: Vec<Value> = vectors.into_iter().map(|v| json!({"values": v})).collect();
    Json(json!({"embeddings": out})).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn test_state() -> Arc<AppState> {
        let mut s = Settings::default();
        s.api_key = Some("secret-k".to_string());
        s.aggregate_enabled = false;
        s.session_file = std::env::temp_dir()
            .join(format!("pg_srv_test_{}.json", std::process::id()))
            .to_string_lossy()
            .to_string();
        let client = EmbeddingClient::new(s.clone()).unwrap();
        let lifecycle = TaskLifecycle::new(s.max_inflight);
        Arc::new(AppState {
            settings: RwLock::new(s),
            client,
            lifecycle,
            config_path: None,
        })
    }

    async fn spawn_test_server(st: Arc<AppState>) -> std::net::SocketAddr {
        let app = Router::new()
            .route("/healthz", get(handle_healthz))
            .route("/__pool", get(handle_pool))
            .route("/v1/models", get(handle_openai_models))
            .route("/v1/embeddings", post(handle_openai_embeddings))
            .route("/v1beta/models", get(handle_gemini_models))
            .route(
                "/v1beta/models/{model_or_action}",
                get(handle_gemini_get_model).post(handle_gemini_post),
            )
            .with_state(st);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    async fn http_raw(addr: SocketAddr, raw_req: &str) -> (u16, String) {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(raw_req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        s.read_to_end(&mut buf).await.unwrap();
        let text = String::from_utf8_lossy(&buf).to_string();
        let code = text
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);
        let body = text.split_once("\r\n\r\n").map(|x| x.1).unwrap_or("").to_string();
        (code, body)
    }

    #[tokio::test]
    async fn healthz_and_pool_expose_verdict_and_configurable_ttl() {
        let addr = spawn_test_server(test_state()).await;
        let (code, body) = http_raw(
            addr,
            "GET /__pool HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(code, 200);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["available"], true);
        assert!(v["ttl_s"].as_f64().unwrap() > 0.0);
        assert!(v["verdict"].as_str().is_some());
    }

    #[tokio::test]
    async fn openai_and_gemini_auth_and_dim_gate() {
        let addr = spawn_test_server(test_state()).await;

        let (c1, _) = http_raw(
            addr,
            "POST /v1/embeddings HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 14\r\nConnection: close\r\n\r\n{\"input\":\"hi\"}",
        )
        .await;
        assert_eq!(c1, 401);

        let b2 = r#"{"content":{"parts":[{"text":"hi"}]},"outputDimensionality":768}"#;
        let req2 = format!(
            "POST /v1beta/models/gemini-embedding-2:embedContent HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nx-goog-api-key: secret-k\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            b2.len(),
            b2
        );
        let (c2, _) = http_raw(addr, &req2).await;
        assert_eq!(c2, 400);

        let b3 = r#"{"contents":[{"parts":[{"text":"hello world"}]}]}"#;
        let req3 = format!(
            "POST /v1beta/models/gemini-embedding-2:countTokens?key=secret-k HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            b3.len(),
            b3
        );
        let (c3, body3) = http_raw(addr, &req3).await;
        assert_eq!(c3, 200);
        let v3: Value = serde_json::from_str(&body3).unwrap();
        assert!(v3["totalTokens"].as_u64().unwrap() >= 1);
    }
}
