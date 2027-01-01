"""App-wide keys derived by the library, and their use in the bridge's configuration."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import logging
import re
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud.bridge_daemon import BridgeConfig, load_bridge_config, main
from pydanfoss_cloud.install_material import (
    APP_CERT_SHA256,
    APP_PACKAGE,
    app_install_material,
    app_sign_key,
    derive_ch_key,
)

ACCOUNT = {"username": "a@example.org", "password": "pw"}


@pytest.fixture(autouse=True)
def _no_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in ("USERNAME", "PASSWORD", "SIGN_KEY", "CH_KEY", "DEVICE_ID", "STATE_DIR"):
        monkeypatch.delenv(f"DANFOSS_{name}", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))


def _load(tmp_path: Path, **options: Any) -> BridgeConfig:
    path = tmp_path / "options.json"
    path.write_text(json.dumps(options), encoding="utf-8")
    return load_bridge_config(argparse.Namespace(), path)


def test_ch_key_formula() -> None:
    cert = ":".join(["AB"] * 32)
    expected = hmac.new(b"client", f"com.example.app_{cert}".encode(), hashlib.sha256).hexdigest()
    assert derive_ch_key("client", "com.example.app", cert) == expected[8:16]
    assert re.fullmatch(r"[0-9a-f]{8}", derive_ch_key())


def test_sign_key_shape() -> None:
    package, cert, s1, s2 = app_sign_key().split("_")
    assert (package, cert) == (APP_PACKAGE, APP_CERT_SHA256)
    assert re.fullmatch(r"([0-9A-F]{2}:){31}[0-9A-F]{2}", cert)
    assert len(s1) == len(s2) == 32


def test_material_of_a_new_client() -> None:
    first, second = app_install_material(), app_install_material()
    assert re.fullmatch(r"[0-9a-f]{44}", first["device_id"])
    assert first["device_id"] != second["device_id"]
    assert (first["sign_key"], first["ch_key"]) == (app_sign_key(), derive_ch_key())


def test_an_account_alone_is_enough(tmp_path: Path) -> None:
    config = _load(tmp_path, **ACCOUNT, sign_key="", ch_key="")
    assert (config.sign_key, config.ch_key) == (app_sign_key(), derive_ch_key())
    assert config.has_cloud_credentials
    assert config.device_id == (tmp_path / "device_id").read_text().strip()
    assert _load(tmp_path, **ACCOUNT).device_id == config.device_id


@pytest.mark.parametrize(
    "typed", [{"sign_key": "sk"}, {"ch_key": "ck"}, {"sign_key": "sk", "ch_key": "ck"}]
)
def test_a_typed_key_wins(tmp_path: Path, typed: dict[str, str]) -> None:
    config = _load(tmp_path, **ACCOUNT, **typed)
    expected = {"sign_key": app_sign_key(), "ch_key": derive_ch_key(), **typed}
    assert {"sign_key": config.sign_key, "ch_key": config.ch_key} == expected


@pytest.mark.parametrize("options", [{}, {"username": "a@example.org"}, {"password": "pw"}])
def test_without_an_account_nothing_changes(tmp_path: Path, options: dict[str, str]) -> None:
    config = _load(tmp_path, mqtt_host="broker", **options)
    assert (config.sign_key, config.ch_key, config.device_id, config.state_dir) == (None,) * 4
    assert not config.has_cloud_credentials
    assert [p.name for p in tmp_path.iterdir()] == ["options.json"]


def test_the_keys_are_not_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    _load(tmp_path, **ACCOUNT)
    assert main(["--options", str(tmp_path / "options.json"), "--dry-run"]) == 0
    assert "configured for broker" in caplog.text
    assert app_sign_key() not in caplog.text and derive_ch_key() not in caplog.text
