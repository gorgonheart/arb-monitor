"""Unit tests for three-state ProxiesConfig, local proxy discovery, router, and CLI."""

from __future__ import annotations

from pathlib import Path

from arb_monitor.config import AppSettings

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_legacy_flat_proxies_dict_deserializes_with_auto_discover_disabled() -> None:
    settings = AppSettings(
        proxies={"default": None, "binance": "http://127.0.0.1:7890"},
    )
    assert settings.proxies.auto_discover is False
    assert settings.proxies.default == "direct"
    assert settings.proxies.policy_for("binance") == "http://127.0.0.1:7890"
    assert settings.proxies.policy_for("kyberswap") == "direct"
    assert settings.proxies.resolve_static("binance") == "http://127.0.0.1:7890"
    assert settings.proxies.resolve_static("kyberswap") is None
    assert settings.proxies.get("default") is None
    assert settings.proxies.get("binance") == "http://127.0.0.1:7890"


def test_structured_yaml_proxies_config_from_settings_example() -> None:
    settings = AppSettings.from_yaml(REPO_ROOT / "config" / "settings.example.yaml")
    assert settings.proxies.auto_discover is True
    assert settings.proxies.default == "auto"
    assert settings.proxies.policy_for("kyberswap") == "auto"
    assert settings.proxies.resolve_static("kyberswap") is None
    assert settings.proxies.prefer_direct_margin_ms == 300.0
