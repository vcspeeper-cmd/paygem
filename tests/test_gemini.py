"""Gemini 协议层纯函数单测。"""
import pytest

from paygem.gemini import (
    MAX_BATCH,
    GeminiError,
    build_batch_embed,
    build_embed_content,
    embed_path,
    parse_embeddings,
)


def test_embed_path():
    assert embed_path("gemini-embedding-2", False) == "/v1beta/models/gemini-embedding-2:embedContent"
    assert (
        embed_path("gemini-embedding-2", True)
        == "/v1beta/models/gemini-embedding-2:batchEmbedContents"
    )


def test_build_embed_content_shape():
    body = build_embed_content("gemini-embedding-2", "hello", output_dimensionality=768)
    assert body["model"] == "models/gemini-embedding-2"
    assert body["content"]["parts"][0]["text"] == "hello"
    assert body["outputDimensionality"] == 768


def test_build_batch_embed_shape_and_limit():
    body = build_batch_embed("gemini-embedding-2", ["a", "b"])
    assert len(body["requests"]) == 2
    assert body["requests"][0]["model"] == "models/gemini-embedding-2"
    with pytest.raises(ValueError):
        build_batch_embed("gemini-embedding-2", ["x"] * (MAX_BATCH + 1))
    with pytest.raises(ValueError):
        build_batch_embed("gemini-embedding-2", [])


def test_parse_embed_content():
    payload = {"embedding": {"values": [0.1, 0.2, 0.3]}}
    assert parse_embeddings(payload) == [[0.1, 0.2, 0.3]]


def test_parse_batch_embed():
    payload = {"embeddings": [{"values": [1, 2]}, {"values": [3, 4]}]}
    got = parse_embeddings(payload, expect=2)
    assert got == [[1.0, 2.0], [3.0, 4.0]]


def test_parse_rejects_error_payload():
    with pytest.raises(GeminiError):
        parse_embeddings({"error": {"message": "payment_required"}})


def test_parse_rejects_count_mismatch():
    payload = {"embeddings": [{"values": [1, 2]}]}
    with pytest.raises(GeminiError):
        parse_embeddings(payload, expect=3)


def test_parse_rejects_dim_mismatch():
    payload = {"embeddings": [{"values": [1, 2]}, {"values": [1, 2, 3]}]}
    with pytest.raises(GeminiError):
        parse_embeddings(payload)


def test_parse_rejects_unknown_shape():
    with pytest.raises(GeminiError):
        parse_embeddings({"foo": 1})
