//! Gemini Embedding 协议构造/解析（纯函数）+ 紧凑 f32 字节预算 LRU 缓存。
//!
//! 关键约束（实测边界）：
//! - 只允许 3072 维（`ONLY_DIM = 3072`）；非 3072 一律拒绝
//! - 网关 `batchEmbedContents` 单批响应超过 ~1MB 会报 `response_metering_failed`；
//!   `3072 维 × 15 条 ≈ 977 KB`，因此默认按 `MAX_RESPONSE_BYTES / (dim * 21.5)` 动态算批上限（=15）
//! - 缓存 key 必须含 `(model, dim, task_type, title, blake2/fnv1a+sha256)`，避免语义空间串台
//! - 向量用 `Arc<[f32]>` 紧凑存储：1 条 3072 维向量仅占 **12 KB**（对比 Python list[float] 的 97 KB 省 8x），
//!   并带硬字节上限 `cache_max_mb`，彻底杜绝 OOM

use lru::LruCache;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use crate::config::{BYTES_PER_DIM, EMBED_MODELS, MAX_RESPONSE_BYTES, ONLY_DIM};

pub fn check_dim(dim: Option<usize>) -> anyhow::Result<usize> {
    match dim {
        None => Ok(ONLY_DIM),
        Some(d) if d == ONLY_DIM => Ok(d),
        Some(d) => anyhow::bail!("只支持 {ONLY_DIM} 维，收到 {d}；其它维度已禁用（MRL 截断会改变向量语义）"),
    }
}

pub fn max_batch_for_dim(dim: Option<usize>) -> anyhow::Result<usize> {
    let d = check_dim(dim)?;
    let n = (MAX_RESPONSE_BYTES as f64 / (d as f64 * BYTES_PER_DIM)) as usize;
    Ok(n.clamp(1, 100))
}

pub fn normalize_model(raw: &str) -> String {
    let s = raw.trim();
    s.strip_prefix("models/").unwrap_or(s).to_string()
}

pub fn embed_path(model: &str, batch: bool) -> String {
    let m = normalize_model(model);
    let method = if batch { "batchEmbedContents" } else { "embedContent" };
    format!("/v1beta/models/{m}:{method}")
}

pub fn build_embed_content(
    model: &str,
    text: &str,
    dim: Option<usize>,
    task_type: Option<&str>,
    title: Option<&str>,
) -> Value {
    let m = normalize_model(model);
    let mut body = json!({
        "model": format!("models/{m}"),
        "content": {"parts": [{"text": text}]},
    });
    if let Some(d) = dim {
        body["outputDimensionality"] = json!(d);
    }
    if let Some(tt) = task_type.filter(|s| !s.is_empty()) {
        body["taskType"] = json!(tt);
    }
    if let Some(t) = title.filter(|s| !s.is_empty()) {
        body["title"] = json!(t);
    }
    body
}

pub fn build_batch_embed(
    model: &str,
    texts: &[String],
    dim: Option<usize>,
    task_type: Option<&str>,
    title: Option<&str>,
) -> anyhow::Result<Value> {
    if texts.is_empty() {
        anyhow::bail!("texts 不能为空");
    }
    let limit = max_batch_for_dim(dim)?;
    if texts.len() > limit {
        anyhow::bail!("单批最多 {limit} 条（dim={}），收到 {}", dim.unwrap_or(ONLY_DIM), texts.len());
    }
    let reqs: Vec<Value> = texts
        .iter()
        .map(|t| build_embed_content(model, t, dim, task_type, title))
        .collect();
    Ok(json!({ "requests": reqs }))
}

pub fn parse_embeddings(payload: &Value, expect: usize) -> anyhow::Result<Vec<Arc<[f32]>>> {
    if let Some(arr) = payload.get("embeddings").and_then(Value::as_array) {
        if arr.len() != expect {
            anyhow::bail!("上游返回 {} 条向量，期望 {expect} 条", arr.len());
        }
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            out.push(extract_vec(item)?);
        }
        return Ok(out);
    }
    if let Some(emb) = payload.get("embedding") {
        if expect != 1 {
            anyhow::bail!("收到单条 embedding，但期望 {expect} 条");
        }
        return Ok(vec![extract_vec(emb)?]);
    }
    anyhow::bail!("无法从上游响应提取向量: {}", payload.to_string().chars().take(240).collect::<String>())
}

fn extract_vec(v: &Value) -> anyhow::Result<Arc<[f32]>> {
    let vals = v
        .get("values")
        .or_else(|| v.get("embedding"))
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("embedding 对象缺少 values 数组"))?;
    let mut out = Vec::with_capacity(vals.len());
    for x in vals {
        let f = x
            .as_f64()
            .ok_or_else(|| anyhow::anyhow!("向量元素非数字"))?;
        out.push(f as f32);
    }
    Ok(Arc::from(out))
}

#[derive(Debug, Clone)]
pub struct GeminiSingleReq {
    pub text: String,
    pub dim: usize,
    pub task_type: Option<String>,
    pub title: Option<String>,
}

pub fn extract_parts_text(body: &Value) -> anyhow::Result<String> {
    let parts = body
        .get("content")
        .and_then(|c| c.get("parts"))
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("request missing content.parts"))?;
    let mut texts = Vec::new();
    for p in parts {
        if let Some(t) = p.get("text").and_then(Value::as_str) {
            texts.push(t);
        } else {
            anyhow::bail!("only text parts are supported in content.parts");
        }
    }
    if texts.is_empty() {
        anyhow::bail!("content.parts must contain at least one text part");
    }
    Ok(texts.join("\n"))
}

pub fn parse_embed_content_req(body: &Value) -> anyhow::Result<GeminiSingleReq> {
    let text = extract_parts_text(body)?;
    let dim_raw = body
        .get("outputDimensionality")
        .or_else(|| body.get("output_dimensionality"))
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let dim = check_dim(dim_raw)?;
    let task_type = body
        .get("taskType")
        .or_else(|| body.get("task_type"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let title = body.get("title").and_then(Value::as_str).map(str::to_string);
    Ok(GeminiSingleReq { text, dim, task_type, title })
}

pub fn parse_batch_embed_reqs(body: &Value) -> anyhow::Result<Vec<GeminiSingleReq>> {
    let reqs = body
        .get("requests")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty())
        .ok_or_else(|| anyhow::anyhow!("requests must be a non-empty array"))?;
    reqs.iter().map(parse_embed_content_req).collect()
}

pub fn count_tokens_text(body: &Value) -> String {
    let mut out = Vec::new();
    if let Some(contents) = body.get("contents").and_then(Value::as_array) {
        for c in contents {
            if let Some(parts) = c.get("parts").and_then(Value::as_array) {
                for p in parts {
                    if let Some(t) = p.get("text").and_then(Value::as_str) {
                        out.push(t);
                    }
                }
            }
        }
    }
    out.join("\n")
}

pub fn count_tokens_response(text: &str) -> Value {
    let n = text.chars().count();
    let est = if n == 0 { 0 } else { (n + 3) / 4 };
    json!({ "totalTokens": est.max(if n > 0 { 1 } else { 0 }) })
}

pub fn models_list_payload(models: &[&str]) -> Value {
    let list: Vec<Value> = models
        .iter()
        .map(|m| {
            json!({
                "name": format!("models/{m}"),
                "baseModelId": m,
                "version": "001",
                "displayName": m,
                "description": "Google Gemini Embedding via paygem (pay.sh MPP)",
                "inputTokenLimit": 2048,
                "outputTokenLimit": ONLY_DIM,
                "supportedGenerationMethods": ["embedContent", "batchEmbedContents", "countTokens"],
            })
        })
        .collect();
    json!({ "models": list })
}

pub fn discovery_doc(root_url: &str) -> Value {
    let root = format!("{}/", root_url.trim_end_matches('/'));
    let models_enum: Vec<String> = EMBED_MODELS.iter().map(|m| format!("models/{m}")).collect();
    json!({
        "kind": "discovery#restDescription",
        "discoveryVersion": "v1",
        "id": "generativelanguage:v1beta",
        "name": "generativelanguage",
        "version": "v1beta",
        "title": "Generative Language API (paygem)",
        "rootUrl": root,
        "servicePath": "",
        "baseUrl": root,
        "supportedModels": models_enum,
    })
}

pub fn gemini_error(code: u16, message: &str, status: &str) -> Value {
    json!({
        "error": {
            "code": code,
            "message": message,
            "status": status,
        }
    })
}

/// 确定性缓存键（含 task_type 与 title，杜绝语义错串）
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub model: String,
    pub dim: usize,
    pub task_type: String,
    pub title: String,
    pub text_hash: u64,
    pub text_len: usize,
}

impl CacheKey {
    pub fn new(
        model: &str,
        dim: usize,
        text: &str,
        task_type: Option<&str>,
        title: Option<&str>,
    ) -> Self {
        Self {
            model: normalize_model(model),
            dim,
            task_type: task_type.unwrap_or("").to_string(),
            title: title.unwrap_or("").to_string(),
            text_hash: fnv1a_64(text.as_bytes()),
            text_len: text.len(),
        }
    }
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// 带字节预算的紧凑 f32 LRU 缓存。
pub struct VectorCache {
    inner: Mutex<VectorCacheInner>,
}

struct VectorCacheInner {
    lru: LruCache<CacheKey, Arc<[f32]>>,
    max_entries: usize,
    max_bytes: usize,
    used_bytes: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct CacheStats {
    pub entries: usize,
    pub used_bytes: usize,
    pub max_bytes: usize,
    pub max_entries: usize,
}

impl VectorCache {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        let cap = NonZeroUsize::new(max_entries.max(1)).unwrap();
        Self {
            inner: Mutex::new(VectorCacheInner {
                lru: LruCache::new(cap),
                max_entries,
                max_bytes,
                used_bytes: 0,
            }),
        }
    }

    fn entry_bytes(k: &CacheKey, v: &Arc<[f32]>) -> usize {
        // Arc<[f32]> 负载 + Key 估算开销
        v.len() * std::mem::size_of::<f32>() + k.model.len() + k.task_type.len() + k.title.len() + 96
    }

    pub fn get(&self, key: &CacheKey) -> Option<Arc<[f32]>> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.max_entries == 0 || g.max_bytes == 0 {
            return None;
        }
        g.lru.get(key).cloned()
    }

    pub fn put(&self, key: CacheKey, vec: Arc<[f32]>) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.max_entries == 0 || g.max_bytes == 0 {
            return;
        }
        let cost = Self::entry_bytes(&key, &vec);
        if cost > g.max_bytes {
            return;
        }
        if let Some(old) = g.lru.pop(&key) {
            let old_cost = Self::entry_bytes(&key, &old);
            g.used_bytes = g.used_bytes.saturating_sub(old_cost);
        }
        while g.lru.len() >= g.max_entries || g.used_bytes + cost > g.max_bytes {
            if let Some((ek, ev)) = g.lru.pop_lru() {
                let ec = Self::entry_bytes(&ek, &ev);
                g.used_bytes = g.used_bytes.saturating_sub(ec);
            } else {
                break;
            }
        }
        g.used_bytes += cost;
        g.lru.put(key, vec);
    }

    pub fn stats(&self) -> CacheStats {
        let g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        CacheStats {
            entries: g.lru.len(),
            used_bytes: g.used_bytes,
            max_bytes: g.max_bytes,
            max_entries: g.max_entries,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EmbeddingResult {
    pub vectors: Vec<Vec<f32>>,
    pub model: String,
    pub dim: usize,
    pub cached: usize,
    pub computed: usize,
    pub batches: usize,
    pub latency_ms: f64,
    pub channels_used: Vec<String>,
}

impl EmbeddingResult {
    pub fn as_openai(&self, model_override: Option<&str>) -> Value {
        let data: Vec<Value> = self
            .vectors
            .iter()
            .enumerate()
            .map(|(i, v)| json!({ "object": "embedding", "index": i, "embedding": v }))
            .collect();
        json!({
            "object": "list",
            "data": data,
            "model": model_override.unwrap_or(&self.model),
            "usage": {
                "prompt_tokens": 0,
                "total_tokens": 0,
                "cached_texts": self.cached,
                "computed_texts": self.computed,
            }
        })
    }

    pub fn as_gemini_single(&self) -> Value {
        let v = self.vectors.first().map(Vec::as_slice).unwrap_or(&[]);
        json!({ "embedding": { "values": v } })
    }

    pub fn as_gemini_batch(&self) -> Value {
        let embs: Vec<Value> = self.vectors.iter().map(|v| json!({ "values": v })).collect();
        json!({ "embeddings": embs })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_3072_dim_allowed() {
        assert_eq!(check_dim(None).unwrap(), 3072);
        assert_eq!(check_dim(Some(3072)).unwrap(), 3072);
        assert!(check_dim(Some(768)).is_err());
        assert!(check_dim(Some(1536)).is_err());
        assert_eq!(max_batch_for_dim(None).unwrap(), 15);
    }

    #[test]
    fn cache_key_separates_task_type_and_title() {
        let k1 = CacheKey::new("gemini-embedding-2", 3072, "hello", Some("RETRIEVAL_QUERY"), None);
        let k2 = CacheKey::new("gemini-embedding-2", 3072, "hello", Some("RETRIEVAL_DOCUMENT"), Some("T"));
        assert_ne!(k1, k2);
    }

    #[test]
    fn cache_respects_byte_budget() {
        // 每条 3072*4 + ~100 ≈ 12.4KB，25KB 预算最多容下 2 条
        let c = VectorCache::new(100, 26_000);
        for i in 0..5 {
            let k = CacheKey::new("gemini-embedding-2", 3072, &format!("t{i}"), None, None);
            c.put(k, Arc::from(vec![i as f32; 3072]));
        }
        let st = c.stats();
        assert!(st.entries <= 2);
        assert!(st.used_bytes <= 26_000);
    }
}
