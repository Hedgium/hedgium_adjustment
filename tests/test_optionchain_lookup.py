"""Open-position lookup fills an empty store without the wide chain download."""

from unittest.mock import patch

from adjustments.option_chain_store import OptionChainStore
from optionchain_lookup import enrich_positions_with_option_chain


def test_enrich_looks_up_open_positions_when_store_is_empty():
    store = OptionChainStore()
    positions = [{
        "tradingsymbol": "NIFTY26DEC25000CE",
        "quantity": 65,
        "exchange": "NFO",
    }]
    fetched = [{
        "zerodha_instrument_token": 101,
        "underlying_symbol": "NIFTY",
        "strike": 25000,
        "option_type": "CE",
        "expiry": "2026-12-29",
        "lot_size": 65,
        "quote_unit": 1,
        "zerodha_tradingsymbol": "NIFTY26DEC25000CE",
        "shoonya_tradingsymbol": "",
        "kotakneo_tradingsymbol": "",
        "exchange": "NFO",
    }]
    with patch(
        "optionchain_lookup._fetch_missing_rows_from_backend",
        return_value=fetched,
    ) as lookup:
        out = enrich_positions_with_option_chain(positions, store)

    lookup.assert_called_once()
    assert store.size() == 1
    assert out[0]["instrument_token"] == 101
    assert out[0]["underlying_symbol"] == "NIFTY"
    assert out[0]["lot_size"] == 65
