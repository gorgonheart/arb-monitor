from __future__ import annotations

from pathlib import Path

from arb_monitor.config import AppSettings, CEXVenueConfig, hydrate_cex_credentials_from_env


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
    assert "config/settings.local.yaml" in gi
    assert ".env" in gi
    assert "reports/" in gi
