"""Skip heavy internal reads when a cheap fingerprint has not changed."""

from __future__ import annotations

import logging
import threading
from typing import Callable

from client import backend_api

logger = logging.getLogger(__name__)

_builders_lock = threading.Lock()
_builders_fingerprint: str | None = None
_builders_payload: dict | None = None

_chains_lock = threading.Lock()
_chains_fingerprint: str | None = None


def _digest(payload: dict | None) -> str:
    if not isinstance(payload, dict) or payload.get("_status"):
        return ""
    return str(payload.get("fingerprint") or "")


def adjustment_builders() -> dict:
    """Return builder config, refetching the heavy payload only when it changed."""
    global _builders_fingerprint, _builders_payload

    try:
        fingerprint = backend_api.get_adjustment_builders_fingerprint()
    except Exception:
        logger.warning("builders fingerprint failed, fetching builders")
        return backend_api.get_adjustment_builders()

    digest = _digest(fingerprint)
    with _builders_lock:
        cached = _builders_payload
        previous = _builders_fingerprint
    if digest and cached is not None and digest == previous:
        logger.info(
            "builders fingerprint unchanged (%s), using cache",
            digest[:12],
        )
        return cached

    payload = backend_api.get_adjustment_builders()
    if digest and not payload.get("_status"):
        with _builders_lock:
            _builders_fingerprint = digest
            _builders_payload = payload
    return payload


def fetch_option_chains(
    *,
    store_size: int,
    underlying_symbols: list[str] | None,
    include_tradingsymbols: list[str] | None,
) -> dict | None:
    """Return a chain payload to load, or None when the in-memory store is still current.

    ``None`` means the caller should keep the store. A fingerprint miss falls
    through to the heavy read, same as before this cache existed.
    """
    global _chains_fingerprint

    def _cached(digest: str) -> bool:
        with _chains_lock:
            return bool(store_size and digest and digest == _chains_fingerprint)

    def _remember(digest: str) -> None:
        global _chains_fingerprint
        if not digest:
            return
        with _chains_lock:
            _chains_fingerprint = digest

    def _load(mode: str) -> dict:
        return backend_api.get_option_chains(
            underlying_symbols or None,
            mode=mode,
            include_tradingsymbols=include_tradingsymbols,
        )

    try:
        auto_fp = backend_api.get_option_chains_fingerprint(
            underlying_symbols or None,
            mode="auto",
            include_tradingsymbols=include_tradingsymbols,
        )
    except Exception:
        logger.warning("option-chains fingerprint failed, fetching chains")
        return _load_legacy(_load)

    auto_digest = _digest(auto_fp)
    if not auto_digest:
        return _load_legacy(_load)

    if int(auto_fp.get("count") or 0) > 0:
        if _cached(auto_digest):
            logger.info("option chains unchanged (%s), skipping reload", auto_digest[:12])
            return None
        resp = _load("auto")
        chains = resp.get("option_chains") or []
        if chains and not resp.get("_status"):
            _remember(auto_digest)
            return resp
        logger.info("option-chains auto mode returned 0 rows — falling back to mode=full")
    else:
        logger.info("option-chains auto mode empty — falling back to mode=full")

    try:
        full_fp = backend_api.get_option_chains_fingerprint(
            underlying_symbols or None,
            mode="full",
            include_tradingsymbols=include_tradingsymbols,
        )
    except Exception:
        logger.warning("option-chains full fingerprint failed, fetching chains")
        full_fp = {}
    full_digest = _digest(full_fp)
    if full_digest and _cached(full_digest):
        logger.info("option chains unchanged (%s), skipping reload", full_digest[:12])
        return None
    resp = _load("full")
    if full_digest and not resp.get("_status"):
        _remember(full_digest)
    return resp


def _load_legacy(load: Callable[[str], dict]) -> dict:
    """Fingerprint endpoint unavailable: previous auto-then-full fetch."""
    resp = load("auto")
    if resp.get("option_chains"):
        return resp
    logger.info("option-chains auto mode returned 0 rows — falling back to mode=full")
    return load("full")
