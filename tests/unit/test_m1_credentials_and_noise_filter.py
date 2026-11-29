from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from arb_monitor.config import AppSettings, CEXVenueConfig, hydrate_cex_credentials_from_env
from arb_monitor.engine.sanity_guard import filter_noisy_stage1_quotes
from arb_monitor.models.market import CoarseQuote


def test_cex_env_hydration_overrides_specific_venue_only(monkeypatch) -> None:
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "ro-bin-key")
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_SECRET", "ro-bin-sec")
    monkeypatch.setenv("ARB_MONITOR_CEX_OKX_PASSWORD", "ro-okx-pass")
    monkeypatch.setenv("ARB_MONITOR_CEX_GATE_API_KEY", "")

    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    by_id = {c.id: c for c in settings.cexs}
    assert by_id["binance"].api_key == "ro-bin-key"
    assert by_id["binance"].api_secret == "ro-bin-sec"
    assert by_id["okx"].password == "ro-okx-pass"
    assert by_id["gate"].api_key is None
    assert settings.thresholds.min_sane_price_usd == 1e-12
    assert settings.thresholds.max_stage1_dex_cex_price_ratio == 100.0


def test_hydrate_cex_credentials_pure_helper_with_explicit_environ() -> None:
    cexs = [
        CEXVenueConfig(id="binance", ccxt_id="binance", api_key="yaml-key"),
        CEXVenueConfig(id="mexc", ccxt_id="mexc"),
    ]
    hydrated = hydrate_cex_credentials_from_env(
        cexs,
        environ={
            "ARB_MONITOR_CEX_BINANCE_API_KEY": "env-key",
            "ARB_MONITOR_CEX_MEXC_API_SECRET": "mexc-sec",
            "ARB_MONITOR_CEX_MEXC_API_KEY": "   ",
        },
    )
    assert hydrated[0].api_key == "env-key"
    assert hydrated[1].api_key is None
    assert hydrated[1].api_secret == "mexc-sec"
    assert cexs[0].api_key == "yaml-key"


def test_gitignore_protects_local_settings_and_env() -> None:
    gi = Path(".gitignore").read_text(encoding="utf-8")
    assert "config/settings.yaml" in gi
    assert "config/settings.local.yaml" in gi
    assert ".env" in gi
    assert "reports/" in gi


def test_settings_example_has_live_probe_timeout_and_jupiter_v1_defaults() -> None:
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    by_id = {c.id: c for c in settings.cexs}
    assert settings.scheduler.stage0_lifi_timeout_s == 180.0
    assert settings.scheduler.stage0_coingecko_timeout_s == 90.0
    assert settings.aggregators.jupiter_base_url == "https://lite-api.jup.ag/swap/v1"
    assert by_id["hyperliquid"].timeout_s == 50.0


def _quote(
    *,
    cid: str,
    symbol: str,
    venue_type: str,
    venue_name: str,
    price_usd: float,
    chain_id: str | None = None,
) -> CoarseQuote:
    now = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)
    venue_key = venue_name if venue_type == "CEX" else f"{venue_name}:{chain_id}"
    return CoarseQuote(
        ts=now,
        canonical_id=cid,
        symbol=symbol,
        venue_type=venue_type,  # type: ignore[arg-type]
        venue_name=venue_name,
        venue_key=venue_key,
        chain_id=chain_id,
        pool_or_pair=f"{symbol}/USDT" if venue_type == "CEX" else "pool1",
        price_usd=price_usd,
        bid_usd=price_usd,
        ask_usd=price_usd,
        volume_24h_usd=50000.0,
        liquidity_usd=6000.0 if venue_type == "DEX" else None,
    )


def test_filter_noisy_stage1_quotes_drops_dust_pool_against_cex() -> None:
    quotes = [
        _quote(cid="endurance", symbol="ACE", venue_type="CEX", venue_name="binance", price_usd=0.073),
        _quote(
            cid="endurance",
            symbol="ACE",
            venue_type="DEX",
            venue_name="uniswap_v4",
            chain_id="eip155:56",
            price_usd=1.875e-18,
        ),
    ]
    clean, dropped = filter_noisy_stage1_quotes(quotes)
    assert dropped == 1
    assert len(clean) == 1
    assert clean[0].venue_type == "CEX"


def test_filter_noisy_stage1_quotes_drops_150x_outlier_but_preserves_split_suspect() -> None:
    quotes = [
        _quote(cid="tok-a", symbol="TOKA", venue_type="CEX", venue_name="binance", price_usd=0.10),
        _quote(cid="tok-a", symbol="TOKA", venue_type="CEX", venue_name="okx", price_usd=0.10),
        _quote(
            cid="tok-a",
            symbol="TOKA",
            venue_type="DEX",
            venue_name="pancakeswap",
            chain_id="eip155:56",
            price_usd=15.0,
        ),
        _quote(
            cid="netflix-ondo-tokenized-stock",
            symbol="NFLXON",
            venue_type="CEX",
            venue_name="gate",
            price_usd=587.06,
        ),
        _quote(
            cid="netflix-ondo-tokenized-stock",
            symbol="NFLXON",
            venue_type="DEX",
            venue_name="raydium",
            chain_id="solana:mainnet",
            price_usd=60.25,
        ),
    ]
    clean, dropped = filter_noisy_stage1_quotes(quotes)
    assert dropped == 1
    cids_and_types = [(q.canonical_id, q.venue_type) for q in clean]
    assert ("tok-a", "DEX") not in cids_and_types
    assert ("netflix-ondo-tokenized-stock", "DEX") in cids_and_types
    assert ("netflix-ondo-tokenized-stock", "CEX") in cids_and_types


def test_filter_noisy_stage1_quotes_preserves_pure_crosschain_dex_without_cex() -> None:
    quotes = [
        _quote(
            cid="pure-dex",
            symbol="PDEX",
            venue_type="DEX",
            venue_name="aerodrome",
            chain_id="eip155:8453",
            price_usd=1.00,
        ),
        _quote(
            cid="pure-dex",
            symbol="PDEX",
            venue_type="DEX",
            venue_name="uniswap",
            chain_id="eip155:42161",
            price_usd=1.30,
        ),
    ]
    clean, dropped = filter_noisy_stage1_quotes(quotes)
    assert dropped == 0
    assert len(clean) == 2

