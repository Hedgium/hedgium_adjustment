"""Index benchmarks stay on the websocket set when the backend has no legs."""

import config as cfg
from main import _with_index_tokens


def test_index_tokens_included_when_backend_returns_none():
    assert _with_index_tokens([]) == sorted(cfg.INDEX_BENCHMARK_TOKENS)


def test_index_tokens_merged_with_builder_tokens():
    merged = _with_index_tokens([101, 256265])
    assert 101 in merged
    for tok in cfg.INDEX_BENCHMARK_TOKENS:
        assert tok in merged
