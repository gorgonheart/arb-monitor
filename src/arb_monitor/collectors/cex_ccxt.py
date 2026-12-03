"""Read-only async CCXT collector for CEX tickers, wallet status, orderbooks, and trades."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import ccxt
import ccxt.async_support as ccxt_async
from pydantic import BaseModel

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.config import CEXVenueConfig
from arb_monitor.engine.normalizer import (
    normalize_cex_ticker_to_coarse_quote,
    normalize_orderbook_snapshot,
)
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.hybrid_dex_networks import enrich_hybrid_dex_networks
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote, OrderBookSnapshot

_REF_QUOTES = ("USDT", "USDC", "USD")
_REF_BASES = ("ETH", "BTC", "SOL", "BNB")
_SPOT_CANDIDATE_QUOTES = ("USDT", "USDC", "USD", "FDUSD", "BTC", "ETH", "SOL", "BNB")
_UNSUPPORTED_SENTINEL = object()


def _opt_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0.0 else None


def _derive_reference_usd_rates(tickers: dict[str, Any]) -> dict[str, float]:
    rates: dict[str, float] = {"USDT": 1.0, "USDC": 1.0, "USD": 1.0, "FDUSD": 1.0}
    for base in _REF_BASES:
        for quote in _REF_QUOTES:
            ticker = tickers.get(f"{base}/{quote}")
            if not isinstance(ticker, dict):
                continue
            price = _opt_float(ticker.get("last") or ticker.get("close"))
            if price is None:
                bid = _opt_float(ticker.get("bid"))
                ask = _opt_float(ticker.get("ask"))
                if bid is not None and ask is not None:
                    price = (bid + ask) / 2.0
            if price is not None and price > 0.0:
                rates[base] = price
                break
    return rates


class WalletNetworkState(BaseModel):
    """Per-(currency, chain_id) CEX deposit/withdraw availability and fee snapshot."""

    deposit_enabled: bool | None = None
    withdraw_enabled: bool | None = None
    withdraw_fee_tokens: float | None = None
    min_withdraw_tokens: float | None = None
    verified: bool = True


class CEXCollector(AbstractBaseCollector):
    """Fault-isolated read-only CCXT exchange collector."""

    def __init__(
        self,
        cfg: CEXVenueConfig,
        *,
        wallet_refresh_s: float = 300.0,
        exchange_client: Any | None = None,
        chain_registry: ChainRegistry | None = None,
        max_retries: int = 2,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        retry_wait_min_s: float = 0.2,
        retry_wait_max_s: float = 1.5,
    ) -> None:
        super().__init__(
            name=cfg.id,
            rate_limit_rps=cfg.rate_limit_rps,
            timeout_s=cfg.timeout_s,
            max_retries=max_retries,
            proxy=cfg.proxy,
            failure_threshold=failure_threshold,
            recovery_timeout_s=recovery_timeout_s,
            retry_wait_min_s=retry_wait_min_s,
            retry_wait_max_s=retry_wait_max_s,
        )
        self.cfg = cfg
        self.wallet_refresh_s = max(0.0, wallet_refresh_s)
        self.chain_registry = chain_registry
        self._owns_exchange = exchange_client is None
        self._exchange = exchange_client if exchange_client is not None else self._build_ccxt_client(cfg)
        self._wallet_cache: dict[tuple[str, str | None], tuple[bool | None, bool | None]] = {}
        self._wallet_network_states: dict[tuple[str, str | None], WalletNetworkState] = {}
        self._wallet_cache_ts: float | None = None
        self._currencies_supported = hasattr(self._exchange, "fetch_currencies")
        self.last_vol15m_verified: dict[str, bool] = {}
        self.last_quote_usd_rates: dict[str, float] = {
            "USDT": 1.0,
            "USDC": 1.0,
            "USD": 1.0,
            "FDUSD": 1.0,
        }

    @staticmethod
    def _build_ccxt_client(cfg: CEXVenueConfig) -> Any:
        exchange_cls = getattr(ccxt_async, cfg.ccxt_id, None)
        if exchange_cls is None and cfg.ccxt_id == "gateio":
            exchange_cls = getattr(ccxt_async, "gate", None)
        if exchange_cls is None:
            raise AttributeError(f"module 'ccxt.async_support' has no attribute '{cfg.ccxt_id}'")
        options: dict[str, Any] = {
            "enableRateLimit": False,
            "timeout": int(cfg.timeout_s * 1000),
            "options": {"defaultType": "spot"},
            "aiohttp_trust_env": False,
        }
        if cfg.requires_auth:
            if cfg.api_key:
                options["apiKey"] = cfg.api_key
            if cfg.api_secret:
                options["secret"] = cfg.api_secret
            if cfg.password:
                options["password"] = cfg.password
        if cfg.proxy:
            if cfg.proxy.lower().startswith("socks"):
                options["socksProxy"] = cfg.proxy
            else:
                options["aiohttp_proxy"] = cfg.proxy
        return exchange_cls(options)

    async def fetch_currencies_guarded(self) -> dict[str, Any] | None:
        """Fetch exchange currencies without tripping circuit breaker on auth/unsupported."""
        if not self._currencies_supported or not hasattr(self._exchange, "fetch_currencies"):
            return None

        async def _fetch() -> dict[str, Any] | None:
            try:
                return await self._exchange.fetch_currencies()
            except (ccxt.AuthenticationError, ccxt.NotSupported):
                self._currencies_supported = False
                return None

        payload = await self._call_with_guards("fetch_currencies", _fetch)
        return payload if isinstance(payload, dict) else None

    async def load_markets_guarded(self) -> dict[str, Any] | None:
        """Load exchange markets without tripping circuit breaker on auth/unsupported."""
        if not hasattr(self._exchange, "load_markets"):
            return None

        async def _fetch() -> dict[str, Any] | None:
            try:
                return await self._exchange.load_markets()
            except (ccxt.AuthenticationError, ccxt.NotSupported):
                return None

        payload = await self._call_with_guards("load_markets", _fetch)
        return payload if isinstance(payload, dict) else None

    async def _maybe_refresh_wallet_status(self) -> None:
        is_hybrid_enriched = self.cfg.ccxt_id.strip().lower() in ("hyperliquid", "aster")
        if not is_hybrid_enriched and (
            not self._currencies_supported or not hasattr(self._exchange, "fetch_currencies")
        ):
            return
        if (
            self._wallet_cache_ts is not None
            and (time.monotonic() - self._wallet_cache_ts) < self.wallet_refresh_s
        ):
            return

        payload = await self.fetch_currencies_guarded()
        if not isinstance(payload, dict) and not is_hybrid_enriched:
            self._wallet_cache_ts = time.monotonic()
            return

        updated: dict[tuple[str, str | None], tuple[bool | None, bool | None]] = {}
        updated_states: dict[tuple[str, str | None], WalletNetworkState] = {}
        has_native_networks = False
        if isinstance(payload, dict):
            for currency_code, entry in payload.items():
                if not isinstance(entry, dict):
                    continue
                code = str(entry.get("code") or currency_code).strip().upper()
                top_dep = entry.get("deposit")
                top_wd = entry.get("withdraw")
                top_dep_bool = bool(top_dep) if top_dep is not None else None
                top_wd_bool = bool(top_wd) if top_wd is not None else None
                entry_wd_limits = (entry.get("limits") or {}).get("withdraw") or {}
                top_fee = _opt_float(entry.get("fee"))
                top_min_wd = _opt_float(entry_wd_limits.get("min"))

                updated[(code, None)] = (top_dep_bool, top_wd_bool)
                updated_states[(code, None)] = WalletNetworkState(
                    deposit_enabled=top_dep_bool,
                    withdraw_enabled=top_wd_bool,
                    withdraw_fee_tokens=top_fee,
                    min_withdraw_tokens=top_min_wd,
                    verified=True,
                )
                networks = entry.get("networks")
                if isinstance(networks, dict):
                    if networks:
                        has_native_networks = True
                    for net_key, net_info in networks.items():
                        if not isinstance(net_info, dict):
                            continue
                        raw_net = str(net_info.get("network") or net_info.get("id") or net_key).strip()
                        chain_id = (
                            self.chain_registry.normalize_chain(raw_net)
                            if self.chain_registry is not None
                            else raw_net
                        )
                        resolved_chain = chain_id or raw_net
                        dep = net_info.get("deposit", top_dep)
                        wd = net_info.get("withdraw", top_wd)
                        dep_bool = bool(dep) if dep is not None else None
                        wd_bool = bool(wd) if wd is not None else None
                        info = net_info.get("info") if isinstance(net_info.get("info"), dict) else {}
                        net_wd_limits = (net_info.get("limits") or {}).get("withdraw") or {}
                        fee_val = None
                        for cand in (
                            net_info.get("fee"),
                            entry.get("fee"),
                            info.get("minFee"),
                            info.get("wdFee"),
                            info.get("withdrawFee"),
                        ):
                            if cand is not None and cand != "":
                                try:
                                    fee_val = float(cand)
                                    break
                                except (TypeError, ValueError):
                                    continue
                        min_wd_val = None
                        for cand in (
                            net_wd_limits.get("min"),
                            entry_wd_limits.get("min"),
                            info.get("minWd"),
                            info.get("withdrawMin"),
                        ):
                            if cand is not None and cand != "":
                                try:
                                    min_wd_val = float(cand)
                                    break
                                except (TypeError, ValueError):
                                    continue
                        updated[(code, resolved_chain)] = (dep_bool, wd_bool)
                        updated_states[(code, resolved_chain)] = WalletNetworkState(
                            deposit_enabled=dep_bool,
                            withdraw_enabled=wd_bool,
                            withdraw_fee_tokens=fee_val,
                            min_withdraw_tokens=min_wd_val,
                            verified=True,
                        )

        if is_hybrid_enriched and not has_native_networks and self.chain_registry is not None:
            markets_payload = await self.load_markets_guarded()
            enriched = enrich_hybrid_dex_networks(
                self.cfg.id,
                self.cfg.ccxt_id,
                payload if isinstance(payload, dict) else None,
                markets_payload,
                self.chain_registry,
            )
            for net in enriched:
                code = net.currency_code.strip().upper()
                updated[(code, net.chain_id)] = (net.deposit_enabled, net.withdraw_enabled)
                updated_states[(code, net.chain_id)] = WalletNetworkState(
                    deposit_enabled=net.deposit_enabled,
                    withdraw_enabled=net.withdraw_enabled,
                    withdraw_fee_tokens=net.withdraw_fee,
                    min_withdraw_tokens=net.min_withdraw,
                    verified=net.wallet_status_verified,
                )

        if updated or isinstance(payload, dict):
            self._wallet_cache = updated
            self._wallet_network_states = updated_states
        self._wallet_cache_ts = time.monotonic()

    def get_wallet_network_states(self) -> dict[tuple[str, str | None], WalletNetworkState]:
        """Return cached per-(currency, chain_id) wallet availability and fee states."""
        return dict(self._wallet_network_states)

    def _resolve_wallet_flags(self, mapping: VenueAssetMapping) -> tuple[bool | None, bool | None]:
        venue_base = mapping.venue_symbol.split("/")[0].strip().upper()
        for code in (venue_base, mapping.base_symbol.strip().upper()):
            if (code, mapping.chain_id) in self._wallet_cache:
                dep, wd = self._wallet_cache[(code, mapping.chain_id)]
                return (
                    mapping.deposit_enabled if dep is None else dep,
                    mapping.withdraw_enabled if wd is None else wd,
                )
            if (code, None) in self._wallet_cache:
                dep, wd = self._wallet_cache[(code, None)]
                return (
                    mapping.deposit_enabled if dep is None else dep,
                    mapping.withdraw_enabled if wd is None else wd,
                )
        return mapping.deposit_enabled, mapping.withdraw_enabled

    async def fetch_coarse_quotes(
        self,
        mappings: Sequence[VenueAssetMapping],
        now_ts: datetime | None = None,
    ) -> list[CoarseQuote]:
        """Fetch and normalize all mapped CEX tickers into USD CoarseQuote records."""
        venue_mappings = [
            m for m in mappings if m.venue_type == "CEX" and m.venue_name == self.cfg.id
        ]
        if not venue_mappings:
            return []

        await self._maybe_refresh_wallet_status()

        async def _fetch_tickers() -> Any:
            if self.cfg.ccxt_id.strip().lower() in ("hyperliquid", "aster"):
                try:
                    return await self._exchange.fetch_tickers(params={"type": "spot"})
                except TypeError:
                    return await self._exchange.fetch_tickers()
            return await self._exchange.fetch_tickers()

        tickers = await self._call_with_guards("fetch_tickers", _fetch_tickers)
        if not isinstance(tickers, dict):
            return []

        ts = now_ts or datetime.now(timezone.utc)
        quote_usd_rates = _derive_reference_usd_rates(tickers)
        self.last_quote_usd_rates = quote_usd_rates
        quotes: list[CoarseQuote] = []

        for mapping in venue_mappings:
            if "/" in mapping.venue_symbol:
                if ":" in mapping.venue_symbol:
                    continue
                candidate_pairs = [mapping.venue_symbol]
            else:
                candidate_pairs = [
                    f"{mapping.venue_symbol}/{q}" for q in _SPOT_CANDIDATE_QUOTES
                ]

            deposit_ok, withdraw_ok = self._resolve_wallet_flags(mapping)
            for pair_symbol in candidate_pairs:
                if ":" in pair_symbol:
                    continue
                ticker = tickers.get(pair_symbol)
                if not isinstance(ticker, dict):
                    continue

                quote_ccy = pair_symbol.split("/", 1)[1].strip().upper()
                quote = normalize_cex_ticker_to_coarse_quote(
                    ts=ts,
                    canonical_id=mapping.canonical_id,
                    base_symbol=mapping.base_symbol,
                    venue_name=self.cfg.id,
                    pair_symbol=pair_symbol,
                    quote_currency=quote_ccy,
                    last_price=_opt_float(ticker.get("last") or ticker.get("close")),
                    bid_price=_opt_float(ticker.get("bid")),
                    ask_price=_opt_float(ticker.get("ask")),
                    quote_volume_24h=_opt_float(ticker.get("quoteVolume")),
                    base_volume_24h=_opt_float(ticker.get("baseVolume")),
                    quote_usd_rates=quote_usd_rates,
                    unit_multiplier=mapping.unit_multiplier,
                    deposit_ok=deposit_ok,
                    withdraw_ok=withdraw_ok,
                )
                if quote is not None:
                    quotes.append(quote)

        return quotes

    async def _fetch_vol15m_usd_guarded(
        self,
        symbol: str,
        quote_usd_rate: float,
        cutoff_ms: int,
    ) -> float | None:
        if quote_usd_rate <= 0.0:
            return None

        use_ohlcv_fallback = self.cfg.ccxt_id.strip().lower() == "hyperliquid"
        if not use_ohlcv_fallback and hasattr(self._exchange, "fetch_trades"):
            async def _fetch_trades() -> Any:
                try:
                    return await self._exchange.fetch_trades(symbol)
                except (ccxt.ArgumentsRequired, ccxt.AuthenticationError, ccxt.NotSupported):
                    return _UNSUPPORTED_SENTINEL

            raw_trades = await self._call_with_guards("fetch_trades", _fetch_trades)
            if raw_trades is _UNSUPPORTED_SENTINEL:
                use_ohlcv_fallback = True
            elif isinstance(raw_trades, list):
                vol_15m_usd = 0.0
                for trade in raw_trades:
                    if not isinstance(trade, dict):
                        continue
                    t_ms = trade.get("timestamp")
                    if t_ms is not None and int(t_ms) < cutoff_ms:
                        continue
                    price = _opt_float(trade.get("price"))
                    amount = _opt_float(trade.get("amount"))
                    if price is not None and amount is not None:
                        vol_15m_usd += price * amount * quote_usd_rate
                    else:
                        cost = _opt_float(trade.get("cost"))
                        if cost is not None:
                            vol_15m_usd += cost * quote_usd_rate
                return vol_15m_usd
            else:
                return None
        elif not use_ohlcv_fallback:
            use_ohlcv_fallback = True

        if use_ohlcv_fallback and hasattr(self._exchange, "fetch_ohlcv"):
            async def _fetch_ohlcv() -> Any:
                try:
                    return await self._exchange.fetch_ohlcv(symbol, "15m", limit=2)
                except (ccxt.ArgumentsRequired, ccxt.AuthenticationError, ccxt.NotSupported):
                    return _UNSUPPORTED_SENTINEL

            raw_ohlcv = await self._call_with_guards("fetch_ohlcv", _fetch_ohlcv)
            if isinstance(raw_ohlcv, list) and raw_ohlcv:
                valid = [c for c in raw_ohlcv if isinstance(c, (list, tuple)) and len(c) >= 6]
                recent = [c for c in valid if c[0] is None or int(c[0]) >= cutoff_ms]
                if not recent and valid:
                    recent = [valid[-1]]
                vol_15m_usd = 0.0
                computed = False
                for candle in recent:
                    close_px = _opt_float(candle[4])
                    base_vol = _opt_float(candle[5])
                    if close_px is not None and base_vol is not None:
                        vol_15m_usd += close_px * base_vol * quote_usd_rate
                        computed = True
                    elif candle[5] is not None and float(candle[5]) == 0.0:
                        computed = True
                return vol_15m_usd if computed else None
        return None

    async def fetch_raw_orderbook_and_vol15m(
        self,
        symbol: str,
        *,
        quote_usd_rate: float,
        unit_multiplier: Decimal = Decimal("1"),
        now_ts: datetime | None = None,
        limit: int = 50,
    ) -> tuple[OrderBookSnapshot | None, OrderBookSnapshot | None, float]:
        """Fetch Stage 2 L2 orderbook (both USD-normalized and raw quote-denominated) and 15m USD volume."""
        ts = now_ts or datetime.now(timezone.utc)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        cutoff_ms = int((ts - timedelta(minutes=15)).timestamp() * 1000)

        raw_book, vol_opt = await asyncio.gather(
            self._call_with_guards(
                "fetch_order_book",
                lambda: self._exchange.fetch_order_book(symbol, limit=limit),
            ),
            self._fetch_vol15m_usd_guarded(symbol, quote_usd_rate, cutoff_ms),
        )
        self.last_vol15m_verified[symbol] = vol_opt is not None
        vol_15m_usd = vol_opt if vol_opt is not None else 0.0

        if not isinstance(raw_book, dict):
            return None, None, vol_15m_usd

        raw_bids = [
            (float(lvl[0]), float(lvl[1]))
            for lvl in (raw_book.get("bids") or [])
            if isinstance(lvl, (list, tuple)) and len(lvl) >= 2
        ]
        raw_asks = [
            (float(lvl[0]), float(lvl[1]))
            for lvl in (raw_book.get("asks") or [])
            if isinstance(lvl, (list, tuple)) and len(lvl) >= 2
        ]

        usd_snapshot = normalize_orderbook_snapshot(
            ts=ts,
            venue_name=self.cfg.id,
            symbol=symbol,
            raw_bids=raw_bids,
            raw_asks=raw_asks,
            quote_usd_rate=quote_usd_rate,
            unit_multiplier=unit_multiplier,
        )
        raw_snapshot = normalize_orderbook_snapshot(
            ts=ts,
            venue_name=self.cfg.id,
            symbol=symbol,
            raw_bids=raw_bids,
            raw_asks=raw_asks,
            quote_usd_rate=1.0,
            unit_multiplier=unit_multiplier,
        )
        return usd_snapshot, raw_snapshot, vol_15m_usd

    async def fetch_orderbook_and_vol15m(
        self,
        symbol: str,
        quote_usd_rate: float,
        unit_multiplier: Decimal = Decimal("1"),
        now_ts: datetime | None = None,
        limit: int = 50,
    ) -> tuple[OrderBookSnapshot | None, float]:
        """Fetch Stage 2 L2 orderbook and trailing 15-minute USD trade volume."""
        usd_snapshot, _, vol_15m_usd = await self.fetch_raw_orderbook_and_vol15m(
            symbol,
            quote_usd_rate=quote_usd_rate,
            unit_multiplier=unit_multiplier,
            now_ts=now_ts,
            limit=limit,
        )
        return usd_snapshot, vol_15m_usd

    async def close(self) -> None:
        """Close the underlying CCXT async exchange session."""
        if self._exchange is not None and hasattr(self._exchange, "close"):
            await self._exchange.close()
        await super().close()
