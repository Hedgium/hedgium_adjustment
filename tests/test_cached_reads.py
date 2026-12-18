"""Heavy internal reads are skipped when the fingerprint is unchanged."""

from unittest.mock import patch

from client import cached_reads


def setup_function():
    cached_reads._builders_fingerprint = None
    cached_reads._builders_payload = None
    cached_reads._chains_fingerprint = None


def test_builders_cache_skips_the_heavy_read_when_fingerprint_matches():
    payload = {"builders": [{"builder_id": 1}], "count": 1}
    with patch.object(cached_reads.backend_api, "get_adjustment_builders_fingerprint", return_value={"fingerprint": "abc", "count": 1, "profile_ids": [7]}) as fp, \
            patch.object(cached_reads.backend_api, "get_adjustment_builders", return_value=payload) as heavy:
        assert cached_reads.adjustment_builders() == payload
        assert cached_reads.adjustment_builders() == payload
    assert fp.call_count == 2
    assert heavy.call_count == 1


def test_builders_cache_refetches_when_fingerprint_changes():
    first = {"builders": [{"builder_id": 1}], "count": 1}
    second = {"builders": [{"builder_id": 1}, {"builder_id": 2}], "count": 2}
    fingerprints = iter([
        {"fingerprint": "one", "count": 1, "profile_ids": [7]},
        {"fingerprint": "two", "count": 2, "profile_ids": [7]},
    ])
    with patch.object(cached_reads.backend_api, "get_adjustment_builders_fingerprint", side_effect=lambda: next(fingerprints)), \
            patch.object(cached_reads.backend_api, "get_adjustment_builders", side_effect=[first, second]) as heavy:
        assert cached_reads.adjustment_builders()["count"] == 1
        assert cached_reads.adjustment_builders()["count"] == 2
    assert heavy.call_count == 2


def test_option_chains_skip_reload_when_auto_fingerprint_matches():
    chains = {"option_chains": [{"zerodha_instrument_token": 1}], "count": 1, "mode": "auto"}
    with patch.object(
        cached_reads.backend_api,
        "get_option_chains_fingerprint",
        return_value={"fingerprint": "chain", "count": 4, "mode": "auto"},
    ), patch.object(cached_reads.backend_api, "get_option_chains", return_value=chains) as heavy:
        assert cached_reads.fetch_option_chains(store_size=0, underlying_symbols=None, include_tradingsymbols=None) == chains
        assert cached_reads.fetch_option_chains(store_size=4, underlying_symbols=None, include_tradingsymbols=None) is None
    assert heavy.call_count == 1
