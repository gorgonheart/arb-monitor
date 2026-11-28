"""Pin `.env` loading: one file must reach both credential readers.

``AppSettings`` resolves ``ARB_MONITOR__*`` through pydantic-settings while
``hydrate_cex_credentials_from_env`` reads ``os.environ`` directly. Before
``runtime.load_env_file`` existed, a fully populated ``.env`` was invisible to
both, so a live run silently went keyless (observed 2026-11-28).
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from arb_monitor.config import AppSettings
from arb_monitor.runtime import load_env_file

_CG_ENV = "ARB_MONITOR__AGGREGATORS__COINGECKO_API_KEY"
_BIN_KEY_ENV = "ARB_MONITOR_CEX_BINANCE_API_KEY"
_BIN_SECRET_ENV = "ARB_MONITOR_CEX_BINANCE_API_SECRET"


def test_env_file_reaches_os_environ(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(_CG_ENV, raising=False)
    env = tmp_path / ".env"
    env.write_text(f'{_CG_ENV}="CG-test-key"\n', encoding="utf-8")

    assert load_env_file(env) is True
    assert os.environ[_CG_ENV] == "CG-test-key"


def test_explicit_export_wins_over_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(_CG_ENV, "exported-value")
    env = tmp_path / ".env"
    env.write_text(f'{_CG_ENV}="from-file"\n', encoding="utf-8")

    load_env_file(env)
    assert os.environ[_CG_ENV] == "exported-value"


def test_missing_file_is_not_an_error(tmp_path: Path) -> None:
    assert load_env_file(tmp_path / "absent.env") is False


def test_settings_and_cex_hydration_see_the_same_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in (_CG_ENV, _BIN_KEY_ENV, _BIN_SECRET_ENV):
        monkeypatch.delenv(name, raising=False)

    env = tmp_path / ".env"
    env.write_text(
        f'{_CG_ENV}="CG-test-key"\n'
        f'{_BIN_KEY_ENV}="ro-bin-key"\n'
        f'{_BIN_SECRET_ENV}="ro-bin-secret"\n',
        encoding="utf-8",
    )
    config_path = tmp_path / "settings.yaml"
    config_path.write_text("cexs:\n  - id: binance\n    ccxt_id: binance\n", encoding="utf-8")

    # Without the loader both readers stay blind to the file.
    blind = AppSettings.from_yaml(config_path)
    assert blind.aggregators.coingecko_api_key is None
    assert next(c for c in blind.cexs if c.id == "binance").api_key is None

    assert load_env_file(env) is True
    settings = AppSettings.from_yaml(config_path)
    assert settings.aggregators.coingecko_api_key == "CG-test-key"
    binance = next(c for c in settings.cexs if c.id == "binance")
    assert binance.api_key == "ro-bin-key"
    assert binance.api_secret == "ro-bin-secret"
