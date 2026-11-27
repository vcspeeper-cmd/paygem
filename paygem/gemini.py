"""Gemini Embedding 协议层：请求构造 + 响应解析（纯函数，零 IO，便于单测）。

网关路径（pay.sh Gemini gateway）：
  POST {gateway}/v1beta/models/{model}:embedContent
  POST {gateway}/v1beta/models/{model}:batchEmbedContents

两者在 gemini-embedding-2 / -001 上均为 ``price_usd = 0.0``，但网关要求先有
MPP session（否则 402 + ``www-authenticate`` 挑战）。
"""
from __future__ import annotations

from typing import Any, Iterable

# 网关对 batchEmbedContents 的响应做计量：实测响应体超过 ~1MB 就返回
# 502 {"error":"response_metering_failed"}。响应大小 ≈ 条数 × 维度 × 21.5B
# （float 的 JSON 文本表示）。实测边界（2026-11-27）：
#   3072 维 15 条 = 977KB 通过 / 16 条 = 1.04MB 失败
#   1536 维 30 条 = 970KB 通过
#    768 维 60 条 = 965KB 通过
# 所以单批条数必须按输出维度动态算，不能硬编码 100。
MAX_RESPONSE_BYTES = 1_000_000
BYTES_PER_DIM = 21.5
DEFAULT_DIM = 3072

# 只允许 3072 维（gemini-embedding-2 的原生维度）。
# 其它维度是 MRL 截断产物：同一文本在不同维度下向量不同、缓存 key 不同、
# 单批条数与吞吐口径也全不同，混用会让结果不可复现。所以统一禁掉。
ONLY_DIM = 3072
SUPPORTED_DIMS: tuple[int, ...] = (ONLY_DIM,)


def check_dim(dim: "int | None") -> int:
    """校验输出维度：只允许 3072（``None`` 视为 3072）。"""
    if dim is None:
        return ONLY_DIM
    try:
        d = int(dim)
    except (TypeError, ValueError):
        raise ValueError(f"dimensions 必须是整数，收到 {dim!r}") from None
    if d not in SUPPORTED_DIMS:
        raise ValueError(
            f"只支持 {ONLY_DIM} 维，收到 {d}；其它维度已禁用（MRL 截断会改变向量语义）"
        )
    return d


def max_batch_for_dim(dim: "int | None" = None) -> int:
    """按输出维度算单批安全条数（网关响应计量上限 ~1MB）。

    维度先过 :func:`check_dim` —— 非 3072 直接抛错，不会静默算出错的批大小。
    """
    d = check_dim(dim)
    return max(1, min(100, int(MAX_RESPONSE_BYTES / (d * BYTES_PER_DIM))))


MAX_BATCH = max_batch_for_dim(DEFAULT_DIM)  # 3072 维 -> 15（向后兼容）


class GeminiError(RuntimeError):
    """网关返回了非预期结构。"""


def embed_path(model: str, batch: bool) -> str:
    method = "batchEmbedContents" if batch else "embedContent"
    return f"/v1beta/models/{model}:{method}"


def build_embed_content(
    model: str,
    text: str,
    output_dimensionality: int | None = None,
    task_type: str | None = None,
    title: str | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "model": f"models/{model}",
        "content": {"parts": [{"text": text}]},
    }
    if output_dimensionality:
        body["outputDimensionality"] = int(output_dimensionality)
    if task_type:
        body["taskType"] = task_type
    if title:
        # title 仅对 RETRIEVAL_DOCUMENT 生效，但会参与向量计算 —— 必须透传，
        # 且必须进缓存 key（见 client._key）。
        body["title"] = title
    return body


def build_batch_embed(
    model: str,
    texts: Iterable[str],
    output_dimensionality: int | None = None,
    task_type: str | None = None,
    title: str | None = None,
) -> dict[str, Any]:
    items = list(texts)
    if not items:
        raise ValueError("texts 不能为空")
    limit = max_batch_for_dim(output_dimensionality)
    if len(items) > limit:
        raise ValueError(
            f"单批最多 {limit} 条（dim={output_dimensionality or DEFAULT_DIM}），收到 {len(items)}"
        )
    reqs = []
    for t in items:
        r: dict[str, Any] = {
            "model": f"models/{model}",
            "content": {"parts": [{"text": t}]},
        }
        if output_dimensionality:
            r["outputDimensionality"] = int(output_dimensionality)
        if task_type:
            r["taskType"] = task_type
        if title:
            r["title"] = title
        reqs.append(r)
    return {"requests": reqs}


def _vec(obj: Any) -> list[float]:
    if not isinstance(obj, dict):
        raise GeminiError(f"embedding 节点不是对象: {type(obj).__name__}")
    vals = obj.get("values")
    if not isinstance(vals, list) or not vals:
        raise GeminiError(f"embedding.values 缺失或为空: {list(obj)[:6]}")
    return [float(x) for x in vals]


def parse_embeddings(payload: Any, expect: int | None = None) -> list[list[float]]:
    """兼容 embedContent / batchEmbedContents 两种响应结构。"""
    if not isinstance(payload, dict):
        raise GeminiError(f"响应不是 JSON 对象: {type(payload).__name__}")

    if "error" in payload:
        err = payload["error"]
        msg = err.get("message") if isinstance(err, dict) else str(err)
        raise GeminiError(f"gateway error: {msg}")

    if "embeddings" in payload:
        vecs = [_vec(x) for x in payload["embeddings"]]
    elif "embedding" in payload:
        vecs = [_vec(payload["embedding"])]
    else:
        raise GeminiError(f"无法识别的响应结构: {list(payload)[:8]}")

    if expect is not None and len(vecs) != expect:
        raise GeminiError(f"向量条数不符: 期望 {expect}，实得 {len(vecs)}")
    dims = {len(v) for v in vecs}
    if len(dims) > 1:
        raise GeminiError(f"同批向量维度不一致: {sorted(dims)}")
    return vecs


def count_tokens_path(model: str) -> str:
    return f"/v1beta/models/{model}:countTokens"


def build_count_tokens(text: str) -> dict[str, Any]:
    return {"contents": [{"parts": [{"text": text}]}]}


# ======================================================================
# Google 原生兼容层
# ======================================================================
# 依据：`GET https://generativelanguage.googleapis.com/$discovery/rest?version=v1beta`
# 实测（2026-11-27）：
#   POST v1beta/{+model}:embedContent        -> EmbedContentRequest  -> EmbedContentResponse
#   POST v1beta/{+model}:batchEmbedContents  -> BatchEmbedContentsRequest -> BatchEmbedContentsResponse
#   POST v1beta/{+model}:countTokens         -> CountTokensRequest  -> CountTokensResponse
#   GET  v1beta/models                       -> ListModelsResponse
#   EmbedContentResponse = {embedding: ContentEmbedding{values[], shape[]}, usageMetadata?}
#   BatchEmbedContentsResponse = {embeddings: [ContentEmbedding]}
#
# 这一层是纯函数（零 IO），HTTP 层只做路由与序列化，便于单测。

# EmbedContentRequest.taskType 的官方枚举（9 个，逐字对齐 Discovery）。
TASK_TYPES: frozenset[str] = frozenset(
    {
        "TASK_TYPE_UNSPECIFIED",
        "RETRIEVAL_QUERY",
        "RETRIEVAL_DOCUMENT",
        "SEMANTIC_SIMILARITY",
        "CLASSIFICATION",
        "CLUSTERING",
        "QUESTION_ANSWERING",
        "FACT_VERIFICATION",
        "CODE_RETRIEVAL_QUERY",
    }
)

# 路径里的 {+model} 是资源名，形如 ``models/gemini-embedding-2``。
_MODEL_PREFIX = "models/"


def normalize_model(name: "str | None") -> str:
    """把 ``models/x`` / ``x`` 统一成裸模型名 ``x``。

    Google 的路径参数是资源名（带 ``models/`` 前缀），请求体里的 ``model``
    字段也是资源名。用户在 SDK 里两种写法都常见，这里统一收口。
    """
    s = (name or "").strip()
    if s.startswith(_MODEL_PREFIX):
        s = s[len(_MODEL_PREFIX) :]
    return s


def _content_texts(content: Any) -> list[str]:
    """从 ``Content`` 里取出 ``parts[].text``。

    embedding 只吃文本：出现 ``inlineData`` 等非文本 part 时明确报错，
    而不是静默忽略（静默忽略会让用户拿到"看起来正常但内容不全"的向量）。
    """
    if not isinstance(content, dict):
        raise ValueError("content 必须是对象，形如 {\"parts\":[{\"text\":\"...\"}]}")
    parts = content.get("parts")
    if not isinstance(parts, list) or not parts:
        raise ValueError("content.parts 必须是非空数组")
    texts: list[str] = []
    for i, p in enumerate(parts):
        if not isinstance(p, dict):
            raise ValueError(f"content.parts[{i}] 必须是对象")
        t = p.get("text")
        if t is None:
            raise ValueError(
                f"content.parts[{i}] 缺少 text；embedding 只支持文本 part"
                "（inlineData / fileData 等媒体 part 请先自行转成文本）"
            )
        if not isinstance(t, str):
            raise ValueError(f"content.parts[{i}].text 必须是字符串")
        texts.append(t)
    return texts


def _pick_config(body: dict[str, Any]) -> dict[str, Any]:
    """合并 ``embedContentConfig`` 与顶层 deprecated 字段。

    Discovery 里 ``taskType`` / ``title`` / ``outputDimensionality`` 都标了
    Deprecated，新写法是 ``embedContentConfig.{task_type,title,output_dimensionality}``。
    两者都给时以 config 为准（与 Google 的服务端行为一致）。
    """
    cfg = body.get("embedContentConfig")
    return cfg if isinstance(cfg, dict) else {}


def _parse_one(req: dict[str, Any], path_model: str) -> dict[str, Any]:
    """解析单个 EmbedContentRequest，返回内部统一的字段包。"""
    if not isinstance(req, dict):
        raise ValueError("requests 里的每一项都必须是对象")

    body_model = normalize_model(req.get("model"))
    if body_model and path_model and body_model != path_model:
        # Google 会拒绝 model 与路径不一致的请求；这里同样拒绝，
        # 否则用户会以为"换了模型"，实际一直用路径里的那个。
        raise ValueError(
            f"model 字段 ({body_model}) 与请求路径 ({path_model}) 不一致"
        )

    texts = _content_texts(req.get("content"))
    cfg = _pick_config(req)

    raw_dim = cfg.get("output_dimensionality", req.get("outputDimensionality"))
    dim = check_dim(raw_dim) if raw_dim is not None else None

    task_type = cfg.get("task_type", req.get("taskType"))
    if task_type is not None:
        if not isinstance(task_type, str) or task_type not in TASK_TYPES:
            raise ValueError(
                f"taskType 非法: {task_type!r}；合法值见 {sorted(TASK_TYPES)}"
            )
        if task_type == "TASK_TYPE_UNSPECIFIED":
            task_type = None

    title = cfg.get("title", req.get("title"))
    if title is not None and not isinstance(title, str):
        raise ValueError("title 必须是字符串")

    return {
        "text": "\n".join(texts) if len(texts) > 1 else texts[0],
        "parts": texts,
        "dim": dim,
        "task_type": task_type,
        "title": title,
    }


def parse_embed_content_request(body: Any, path_model: str) -> dict[str, Any]:
    """解析 ``:embedContent`` 请求体。

    返回 ``{"text", "parts", "dim", "task_type", "title"}``。
    多个 ``parts[].text`` 按换行拼接成一段内容（Google 的 embedding 只产出
    一个向量，多 part 视作同一段文本）。
    """
    if not isinstance(body, dict):
        raise ValueError("请求体必须是 JSON 对象")
    return _parse_one(body, normalize_model(path_model))


def parse_batch_embed_requests(body: Any, path_model: str) -> list[dict[str, Any]]:
    """解析 ``:batchEmbedContents`` 请求体，返回与 ``requests`` 同序的字段包列表。"""
    if not isinstance(body, dict):
        raise ValueError("请求体必须是 JSON 对象")
    reqs = body.get("requests")
    if not isinstance(reqs, list) or not reqs:
        raise ValueError("requests 必须是非空数组")
    pm = normalize_model(path_model)
    return [_parse_one(r, pm) for r in reqs]


# HTTP 状态码 -> Google canonical status 字符串（Discovery 的 error.status）。
_STATUS_BY_CODE: dict[int, str] = {
    400: "INVALID_ARGUMENT",
    401: "UNAUTHENTICATED",
    403: "PERMISSION_DENIED",
    404: "NOT_FOUND",
    409: "ABORTED",
    429: "RESOURCE_EXHAUSTED",
    499: "CANCELLED",
    500: "INTERNAL",
    502: "UNAVAILABLE",
    503: "UNAVAILABLE",
    504: "DEADLINE_EXCEEDED",
}


def gemini_error(code: int, message: str, status: "str | None" = None) -> dict[str, Any]:
    """构造 Google 原生错误体：``{"error":{"code","message","status"}}``。

    这是 ``google-genai`` SDK 唯一认识的错误结构；返回 OpenAI 的
    ``{"error":{"message","type"}}`` 会让 SDK 抛不出正确的异常类型。
    """
    return {
        "error": {
            "code": int(code),
            "message": str(message),
            "status": status or _STATUS_BY_CODE.get(int(code), "UNKNOWN"),
        }
    }


def models_list_payload(models: Iterable[str]) -> dict[str, Any]:
    """``GET /v1beta/models`` 的 Google 原生响应。"""
    return {
        "models": [
            {
                "name": f"models/{m}",
                "baseModelId": m,
                "version": "001",
                "displayName": m,
                "description": "Gemini embedding model served by paygem (USDT pay-per-use).",
                "inputTokenLimit": 2048,
                "outputDimensionality": ONLY_DIM,
                "supportedGenerationMethods": [
                    "embedContent",
                    "batchEmbedContents",
                    "countTokens",
                ],
            }
            for m in models
        ]
    }


def count_tokens_response(text: str) -> dict[str, Any]:
    """``:countTokens`` 的响应（``CountTokensResponse``）。

    这是**估算**：paygem 不跑 tokenizer，按 UTF-8 字节数 / 3 向上取整。
    英文约 4 char/token（1 byte/char → 0.33 token/char，略高估），
    中文约 3 byte/字（→ 1 token/字，接近实际）。高估对计费侧安全。
    """
    n = max(1, (len(text.encode("utf-8")) + 2) // 3)
    return {"totalTokens": n}


def discovery_doc(root_url: str, models: Iterable[str]) -> dict[str, Any]:
    """裁剪版 Gemini Discovery 文档，``rootUrl`` 指向本服务。

    对应 pay.sh 官方 ``pay gate api --openapi <Google Discovery JSON>`` 的做法：
    把 ``rootUrl`` 重写到网关自身，下游 agent/SDK 不必知道上游 URL。
    paygem 直接内置这份裁剪文档，用户不需要准备任何 YAML。
    """
    base = root_url.rstrip("/") + "/"
    return {
        "kind": "discovery#restDescription",
        "discoveryVersion": "v1",
        "id": "generativelanguage:v1beta",
        "name": "generativelanguage",
        "version": "v1beta",
        "title": "Gemini Embedding (paygem)",
        "description": (
            "Gemini-compatible embedding API, paid per request in USDT via HTTP 402. "
            "Drop-in replacement: point base_url here."
        ),
        "rootUrl": base,
        "servicePath": "",
        "baseUrl": base,
        "batchPath": "batch",
        "protocol": "rest",
        "schemas": {
            "Content": {
                "id": "Content",
                "type": "object",
                "properties": {
                    "parts": {"type": "array", "items": {"$ref": "Part"}},
                    "role": {"type": "string"},
                },
            },
            "Part": {
                "id": "Part",
                "type": "object",
                "properties": {"text": {"type": "string"}},
            },
            "ContentEmbedding": {
                "id": "ContentEmbedding",
                "type": "object",
                "properties": {
                    "values": {"type": "array", "items": {"type": "number"}},
                    "shape": {"type": "array", "items": {"type": "integer"}},
                },
            },
            "EmbedContentRequest": {
                "id": "EmbedContentRequest",
                "type": "object",
                "properties": {
                    "model": {"type": "string"},
                    "content": {"$ref": "Content"},
                    "taskType": {"type": "string", "enum": sorted(TASK_TYPES)},
                    "title": {"type": "string"},
                    "outputDimensionality": {"type": "integer"},
                },
                "required": ["model", "content"],
            },
            "EmbedContentResponse": {
                "id": "EmbedContentResponse",
                "type": "object",
                "properties": {"embedding": {"$ref": "ContentEmbedding"}},
            },
            "BatchEmbedContentsRequest": {
                "id": "BatchEmbedContentsRequest",
                "type": "object",
                "properties": {
                    "requests": {
                        "type": "array",
                        "items": {"$ref": "EmbedContentRequest"},
                    }
                },
                "required": ["requests"],
            },
            "BatchEmbedContentsResponse": {
                "id": "BatchEmbedContentsResponse",
                "type": "object",
                "properties": {
                    "embeddings": {
                        "type": "array",
                        "items": {"$ref": "ContentEmbedding"},
                    }
                },
            },
            "CountTokensRequest": {
                "id": "CountTokensRequest",
                "type": "object",
                "properties": {"contents": {"type": "array", "items": {"$ref": "Content"}}},
            },
            "CountTokensResponse": {
                "id": "CountTokensResponse",
                "type": "object",
                "properties": {"totalTokens": {"type": "integer"}},
            },
            "Model": {
                "id": "Model",
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "baseModelId": {"type": "string"},
                    "displayName": {"type": "string"},
                    "outputDimensionality": {"type": "integer"},
                    "supportedGenerationMethods": {
                        "type": "array",
                        "items": {"type": "string"},
                    },
                },
            },
            "ListModelsResponse": {
                "id": "ListModelsResponse",
                "type": "object",
                "properties": {"models": {"type": "array", "items": {"$ref": "Model"}}},
            },
        },
        "resources": {
            "models": {
                "methods": {
                    "embedContent": {
                        "id": "generativelanguage.models.embedContent",
                        "path": "v1beta/{+model}:embedContent",
                        "httpMethod": "POST",
                        "description": "Embed a single piece of content.",
                        "parameterOrder": ["model"],
                        "parameters": {
                            "model": {
                                "type": "string",
                                "required": True,
                                "location": "path",
                                "pattern": "^models/[^/]+$",
                            }
                        },
                        "request": {"$ref": "EmbedContentRequest"},
                        "response": {"$ref": "EmbedContentResponse"},
                    },
                    "batchEmbedContents": {
                        "id": "generativelanguage.models.batchEmbedContents",
                        "path": "v1beta/{+model}:batchEmbedContents",
                        "httpMethod": "POST",
                        "description": "Embed a batch of contents in one call.",
                        "parameterOrder": ["model"],
                        "parameters": {
                            "model": {
                                "type": "string",
                                "required": True,
                                "location": "path",
                                "pattern": "^models/[^/]+$",
                            }
                        },
                        "request": {"$ref": "BatchEmbedContentsRequest"},
                        "response": {"$ref": "BatchEmbedContentsResponse"},
                    },
                    "countTokens": {
                        "id": "generativelanguage.models.countTokens",
                        "path": "v1beta/{+model}:countTokens",
                        "httpMethod": "POST",
                        "description": "Estimate token count for content.",
                        "parameterOrder": ["model"],
                        "parameters": {
                            "model": {
                                "type": "string",
                                "required": True,
                                "location": "path",
                                "pattern": "^models/[^/]+$",
                            }
                        },
                        "request": {"$ref": "CountTokensRequest"},
                        "response": {"$ref": "CountTokensResponse"},
                    },
                    "get": {
                        "id": "generativelanguage.models.get",
                        "path": "v1beta/{+name}",
                        "httpMethod": "GET",
                        "parameterOrder": ["name"],
                        "parameters": {
                            "name": {
                                "type": "string",
                                "required": True,
                                "location": "path",
                                "pattern": "^models/[^/]+$",
                            }
                        },
                        "response": {"$ref": "Model"},
                    },
                    "list": {
                        "id": "generativelanguage.models.list",
                        "path": "v1beta/models",
                        "httpMethod": "GET",
                        "response": {"$ref": "ListModelsResponse"},
                    },
                }
            }
        },
        "paygem": {
            "models": list(models),
            "outputDimensionality": ONLY_DIM,
            "auth": ["x-goog-api-key", "?key=", "Authorization: Bearer"],
        },
    }
