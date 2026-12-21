"""
Live broker positions manager for the stream worker.

Periodically fetches live positions directly from the broker via the
``GET /internal/positions/live/{profile_id}`` endpoint (one call per
builder's master profile).  Profile IDs are supplied by the caller from
the ``adjustments/builders`` response (``master_profile_id`` field).

Falls back to the aggregated ``GET /internal/positions/live`` endpoint if
no profile IDs are provided.

Maps positions to active builders by underlying symbol and exposes the
instrument tokens so that the WebSocket subscription set can be updated
dynamically.
"""

from __future__ import annotations

import copy
import logging
import threading
from datetime import date
from typing import Optional

from client import backend_api
from market_sessions import derivative_exchanges_open, position_in_derivative_session

logger = logging.getLogger(__name__)


class LivePositionsManager:
    """
    Manages live broker positions and their mapping to strategy builders.

    Thread-safety: all mutable state is protected by ``_lock``.  The refresh
    loop in ``main.py`` calls ``refresh()`` from its own thread; ``map_to_builders``
    is called from the ``AdjustmentRunner`` thread.

    Usage::

        pm = LivePositionsManager()
        pm.set_profile_ids([101, 203])   # from adjustments/builders response
        changed = pm.refresh()           # fetch from broker via backend
        builders_live = pm.map_to_builders(builders_raw)
        new_tokens = pm.get_all_tokens()
    """

    def __init__(self, option_chain_store=None) -> None:
        self._lock = threading.Lock()
        self._positions: list[dict] = []
        self._tokens: set[int] = set()
        self._last_signature: str = ""
        self._profile_ids: list[int] = []
        self._option_chain_store = option_chain_store

    def set_profile_ids(self, profile_ids: list[int]) -> None:
        """Update the set of master profile IDs to fetch positions for."""
        with self._lock:
            self._profile_ids = list(profile_ids)

    # ── public ────────────────────────────────────────────────────────────────

    def refresh(self) -> bool:
        """
        Fetch live positions directly from the broker for each master profile
        and update internal state.

        Each profile is queried via ``GET /internal/positions/live/{profile_id}``
        which calls the broker API directly (not the DB positions table).

        Falls back to the aggregated ``GET /internal/positions/live`` if no
        profile IDs have been set yet.

        Returns ``True`` if the set of instrument tokens changed (caller should
        then update WebSocket subscriptions), ``False`` otherwise.
        """
        with self._lock:
            profile_ids = list(self._profile_ids)

        if profile_ids:
            raw_positions = self._fetch_by_profiles(profile_ids)
        else:
            # Fallback: use aggregated endpoint (complex builder→TC→profile lookup)
            raw_positions = self._fetch_aggregated()

        if not raw_positions:
            logger.debug("LivePositionsManager.refresh: no live positions returned")
        else:
            logger.info(
                "LivePositionsManager.refresh: %s live positions across %s profile(s)",
                len(raw_positions), len(profile_ids) if profile_ids else "?",
            )

        new_tokens: set[int] = set()
        active_exchanges = derivative_exchanges_open()
        session_positions: list[dict] = []
        for pos in raw_positions:
            if not position_in_derivative_session(pos, active_exchanges):
                continue
            session_positions.append(pos)
            tok = pos.get("instrument_token")
            if tok is not None:
                try:
                    new_tokens.add(int(tok))
                except (TypeError, ValueError):
                    pass

        # Signature: sorted token list as string — cheap change detector
        new_sig = ",".join(str(t) for t in sorted(new_tokens))
        changed = new_sig != self._last_signature

        with self._lock:
            self._positions = session_positions
            self._tokens = new_tokens
            self._last_signature = new_sig

        if changed:
            logger.info(
                "LivePositionsManager.refresh: token set changed → %s tokens",
                len(new_tokens),
            )

        return changed

    def _fetch_by_profiles(self, profile_ids: list[int]) -> list[dict]:
        """
        Call ``GET /internal/positions/live/{profile_id}`` for each profile.

        The per-profile endpoint calls the broker API directly and returns raw
        net positions (tradingsymbol, quantity, exchange, instrument_token,
        average_price, last_price, product, …).

        We enrich each position with OptionChain metadata so the result has the
        same shape that ``map_to_builders`` expects: underlying_symbol, strike,
        option_type, expiry, lot_size, instrument_token (zerodha).
        """
        from client import backend_api as _api

        all_positions: list[dict] = []
        for pid in dict.fromkeys(profile_ids):  # deduplicate, preserving order
            try:
                resp = _api.get_live_positions_for_profile(pid)

            except Exception as exc:
                logger.warning(
                    "LivePositionsManager: profile_id=%s fetch error: %s", pid, exc
                )
                continue

            if resp.get("status") == "error" or resp.get("detail"):
                logger.warning(
                    "LivePositionsManager: profile_id=%s broker error: %s",
                    pid, resp.get("detail") or resp.get("status"),
                )
                continue

            net = (resp.get("data") or {}).get("net") or []
            for pos in net:
                qty = pos.get("quantity") or 0
                try:
                    qty = float(qty)
                except (TypeError, ValueError):
                    qty = 0.0
                if qty == 0:
                    continue
                p = dict(pos)
                p["profile_id"] = pid
                all_positions.append(p)

        if not all_positions:
            return []

        # Enrich from the in-memory store when present, otherwise look up only
        # the open-position tradingsymbols. Adjustment delta does not need the
        # wide auto-mode chain window.
        from optionchain_lookup import enrich_positions_with_option_chain

        store = self._option_chain_store
        if store is None:
            from adjustments.option_chain_store import OptionChainStore

            store = OptionChainStore()
            self._option_chain_store = store
        return enrich_positions_with_option_chain(all_positions, store)

    def _fetch_aggregated(self) -> list[dict]:
        """Fallback: use the aggregated backend endpoint (legacy path)."""
        try:
            resp = backend_api.get_live_positions()
        except Exception as exc:
            logger.warning("LivePositionsManager._fetch_aggregated error: %s", exc)
            return []
        return resp.get("positions") or []

    def get_all_tokens(self) -> set[int]:
        """Return the set of all instrument tokens from live positions."""
        with self._lock:
            return set(self._tokens)

    def get_tradingsymbols(self) -> list[str]:
        """Return deduplicated tradingsymbols from the current live positions."""
        with self._lock:
            symbols: list[str] = []
            seen: set[str] = set()
            for pos in self._positions:
                ts = (pos.get("tradingsymbol") or "").strip()
                if not ts:
                    continue
                key = ts.upper()
                if key in seen:
                    continue
                seen.add(key)
                symbols.append(ts)
            return symbols

    def get_positions(self) -> list[dict]:
        """Return a snapshot of the current live positions list."""
        with self._lock:
            return copy.deepcopy(self._positions)

    def map_to_builders(self, builders: list[dict]) -> list[dict]:
        """
        Replace each builder's ``positions`` list with live broker positions
        that match the builder's underlying symbols (derived from its legs).

        Prefer positions from the builder's ``master_profile_id`` so that
        shared-broker / multi-profile fetches do not double-count the same
        book.  Also dedupe by (tradingsymbol, exchange, product).

        Falls back to in-session DB book positions when the broker has no live
        match. Positions on a closed exchange (hours or holiday) are dropped,
        so a closed NSE book is not adjusted from the last database snapshot.

        Returns a new list; the original ``builders`` dicts are not mutated.
        """
        with self._lock:
            live_positions = list(self._positions)

        active_exchanges = derivative_exchanges_open()

        if not live_positions:
            return [
                _builder_with_session_book(builder, active_exchanges)
                for builder in builders
            ]

        # Group live positions by underlying and by (profile_id, underlying)
        live_by_underlying: dict[str, list[dict]] = {}
        live_by_profile_underlying: dict[tuple[int, str], list[dict]] = {}
        for pos in live_positions:
            u = (pos.get("underlying_symbol") or "").strip().upper()
            if not u:
                continue
            live_by_underlying.setdefault(u, []).append(pos)
            raw_pid = pos.get("profile_id")
            if raw_pid is None:
                continue
            try:
                pid = int(raw_pid)
            except (TypeError, ValueError):
                continue
            live_by_profile_underlying.setdefault((pid, u), []).append(pos)

        result: list[dict] = []
        for builder in builders:
            b = dict(builder)

            # Collect underlyings from legs
            underlyings: set[str] = set()
            for leg in b.get("legs") or []:
                sym = (leg.get("symbol") or "").strip().upper()
                if sym:
                    underlyings.add(sym)

            master_pid: Optional[int] = None
            raw_master = b.get("master_profile_id")
            if raw_master is not None:
                try:
                    master_pid = int(raw_master)
                except (TypeError, ValueError):
                    master_pid = None

            # Prefer the builder's master profile; fall back to all profiles
            # only when master_profile_id is missing.
            matched: list[dict] = []
            for u in underlyings:
                if master_pid is not None:
                    matched.extend(live_by_profile_underlying.get((master_pid, u)) or [])
                else:
                    matched.extend(live_by_underlying.get(u) or [])

            matched = _positions_in_session(
                _dedupe_live_positions(matched),
                active_exchanges,
            )

            if matched:
                # Normalize live positions into the same shape as book positions
                b["positions"] = [_normalize_live_position(pos) for pos in matched]
                logger.info(
                    "LivePositionsManager.map_to_builders: builder_id=%s → "
                    "%s live positions matched (underlyings=%s profile_id=%s)",
                    b.get("builder_id"), len(matched), sorted(underlyings), master_pid,
                )
            else:
                kept = _positions_in_session(b.get("positions") or [], active_exchanges)
                b["positions"] = kept
                unenriched = sum(
                    1 for p in live_positions
                    if not (p.get("underlying_symbol") or "").strip()
                )
                if kept:
                    logger.warning(
                        "LivePositionsManager.map_to_builders: builder_id=%s — "
                        "no live match for underlyings=%s profile_id=%s "
                        "(live_total=%s unenriched=%s) → keeping %s in-session DB positions",
                        b.get("builder_id"), sorted(underlyings), master_pid,
                        len(live_positions), unenriched, len(kept),
                    )
                else:
                    logger.info(
                        "LivePositionsManager.map_to_builders: builder_id=%s — "
                        "no in-session book (underlyings=%s open=%s)",
                        b.get("builder_id"),
                        sorted(underlyings),
                        sorted(active_exchanges),
                    )

            result.append(b)

        return result


# ──────────────────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────────────────

def _positions_in_session(positions: list[dict], active_exchanges: frozenset[str]) -> list[dict]:
    return [
        pos for pos in positions
        if position_in_derivative_session(pos, active_exchanges)
    ]


def _builder_with_session_book(builder: dict, active_exchanges: frozenset[str]) -> dict:
    """Shallow copy with DB positions limited to the current session."""
    copied = dict(builder)
    copied["positions"] = _positions_in_session(
        copied.get("positions") or [],
        active_exchanges,
    )
    return copied


def _dedupe_live_positions(positions: list[dict]) -> list[dict]:
    """
    Drop duplicate live rows for the same (tradingsymbol, exchange, product).

    Shared broker accounts fetched under multiple profiles can otherwise
    inflate quantity / net Greeks when positions are matched by underlying.
    """
    seen: set[tuple[str, str, str]] = set()
    out: list[dict] = []
    for pos in positions:
        ts = (pos.get("tradingsymbol") or "").strip().upper()
        if not ts:
            continue
        ex = (pos.get("exchange") or "").strip().upper()
        product = (pos.get("product") or "").strip().upper()
        key = (ts, ex, product)
        if key in seen:
            continue
        seen.add(key)
        out.append(pos)
    return out


def _normalize_live_position(pos: dict) -> dict:
    """
    Convert a live-broker position dict (from /internal/positions/live) to the
    shape expected by ``adjustments/greeks.py::compute_greeks_for_builder``.

    The backend endpoint already resolves ``instrument_token`` to the Zerodha
    token for all broker types (Zerodha, Shoonya, KotakNeo), so we can use it
    directly for tick lookups in Redis.

    The builder data from ``adjustments_builders`` uses::

        {position_id, instrument, quantity, exchange,
         zerodha_instrument_token, underlying_symbol, strike,
         option_type, expiry (ISO str), lot_size, quote_unit}

    Zerodha MCX/NCO/CDS broker quantity is lot count; expand to canonical economic
    units so quote_unit scaling in get_greeks_for_position is consistent with
    Hedgium book qty.
    """
    expiry_raw = pos.get("expiry")
    qty = pos.get("quantity") or 0
    try:
        qty_int = int(float(qty))
    except (TypeError, ValueError):
        qty_int = 0
    exchange = (pos.get("exchange") or "NFO").strip().upper() or "NFO"
    lot_size = max(1, int(pos.get("lot_size") or 1))
    try:
        quote_unit = float(pos.get("quote_unit") or 1)
    except (TypeError, ValueError):
        quote_unit = 1.0
    if quote_unit <= 0:
        quote_unit = 1.0

    broker = (pos.get("broker_name") or "").strip().upper()
    # Zerodha MCX/NCO/CDS APIs use lot count; Hedgium Greeks expect economic units.
    if broker == "ZERODHA" and exchange in {"MCX", "NCO", "CDS"} and lot_size > 1:
        qty_int = qty_int * lot_size

    return {
        "position_id": None,
        "instrument": pos.get("tradingsymbol") or "",
        "quantity": qty_int,
        "exchange": exchange,
        "zerodha_instrument_token": pos.get("instrument_token"),
        "underlying_symbol": (pos.get("underlying_symbol") or "").strip().upper() or None,
        "strike": pos.get("strike"),
        "option_type": pos.get("option_type"),
        "expiry": expiry_raw,
        "lot_size": lot_size,
        "quote_unit": quote_unit,
        "broker_name": pos.get("broker_name") or "",
    }
