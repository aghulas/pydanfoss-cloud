"""Stored cloud session (restart without a new login) and the device label sent at login."""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from pydanfoss_cloud import bridge_daemon
from pydanfoss_cloud._tuya import http as tuya_http
from pydanfoss_cloud.bridge_daemon import BridgeConfig, _persist_session, load_bridge_config
from pydanfoss_cloud.client import CloudClient
from pydanfoss_cloud.session_store import (
    SESSION_FILE,
    StoredSession,
    fingerprint,
    load_session,
    save_session,
)

SESSION = {"sid": "sid-synthetic", "ecode": "ecode-synthetic"}
IDENT = {"uid": "uid-synthetic", "partner_identity": "partner-synthetic"}


def test_roundtrip_with_identity(tmp_path: Path) -> None:
    assert save_session(tmp_path, "a@example.org", "dev1", SESSION, IDENT) is True
    assert load_session(tmp_path, "a@example.org", "dev1") == StoredSession(
        sid="sid-synthetic",
        ecode="ecode-synthetic",
        uid="uid-synthetic",
        partner_identity="partner-synthetic",
    )


def test_file_is_private(tmp_path: Path) -> None:
    save_session(tmp_path, "a@example.org", "dev1", SESSION, IDENT)
    mode = stat.S_IMODE(os.stat(tmp_path / SESSION_FILE).st_mode)
    assert mode == 0o600
    assert [p.name for p in tmp_path.iterdir()] == [SESSION_FILE]  # no temp file left


def test_username_is_case_and_space_insensitive(tmp_path: Path) -> None:
    save_session(tmp_path, "A@Example.org ", "dev1", SESSION, IDENT)
    assert load_session(tmp_path, "a@example.org", "dev1") is not None


@pytest.mark.parametrize(
    ("username", "device_id"), [("other@example.org", "dev1"), ("a@example.org", "dev2")]
)
def test_other_account_or_device_is_ignored(tmp_path: Path, username: str, device_id: str) -> None:
    save_session(tmp_path, "a@example.org", "dev1", SESSION, IDENT)
    assert load_session(tmp_path, username, device_id) is None


def test_fingerprint_hides_the_inputs() -> None:
    fp = fingerprint("a@example.org", "dev1")
    assert "example" not in fp and "dev1" not in fp


@pytest.mark.parametrize(
    "content",
    ["", "not json", "[]", '{"format": 99}', '{"format": 1, "sid": "", "ecode": ""}'],
)
def test_unreadable_or_invalid_file_is_ignored(tmp_path: Path, content: str) -> None:
    (tmp_path / SESSION_FILE).write_text(content, encoding="utf-8")
    assert load_session(tmp_path, "a@example.org", "dev1") is None


def test_missing_file_is_ignored(tmp_path: Path) -> None:
    assert load_session(tmp_path, "a@example.org", "dev1") is None


def test_incomplete_session_is_not_saved(tmp_path: Path) -> None:
    assert (
        save_session(tmp_path, "a@example.org", "dev1", {"sid": "x", "ecode": None}, IDENT) is False
    )
    assert not (tmp_path / SESSION_FILE).exists()


def test_unwritable_state_dir_returns_false(tmp_path: Path) -> None:
    blocker = tmp_path / "blocker"
    blocker.write_text("x", encoding="utf-8")  # a file where the directory should be
    assert save_session(blocker / "sub", "a@example.org", "dev1", SESSION, IDENT) is False


def test_identity_is_optional(tmp_path: Path) -> None:
    save_session(
        tmp_path, "a@example.org", "dev1", SESSION, {"uid": None, "partner_identity": None}
    )
    stored = load_session(tmp_path, "a@example.org", "dev1")
    assert stored is not None and stored.uid is None and stored.partner_identity is None


def test_content_never_in_a_world_readable_name(tmp_path: Path) -> None:
    save_session(tmp_path, "a@example.org", "dev1", SESSION, IDENT)
    raw = json.loads((tmp_path / SESSION_FILE).read_text(encoding="utf-8"))
    assert "a@example.org" not in json.dumps(raw)  # the account is stored as a fingerprint only


# --- the client built from a stored session -------------------------------------------------


def test_client_restores_identity_without_login() -> None:
    client = CloudClient(
        "a@example.org",
        "pw",
        "33",
        "sign",
        "dev1",
        "ch",
        sid="sid-synthetic",
        ecode="ecode-synthetic",
        uid="uid-synthetic",
        partner_identity="partner-synthetic",
    )
    assert client.session == SESSION
    assert client.mqtt_identity == IDENT


# --- _persist_session ------------------------------------------------------------------------


def _config(tmp_path: Path) -> BridgeConfig:
    return BridgeConfig(username="a@example.org", device_id="dev1", state_dir=tmp_path)


def _fake_client(session: dict[str, str | None]) -> Any:
    return SimpleNamespace(session=session, mqtt_identity=IDENT)


def test_persist_writes_once_then_only_on_change(tmp_path: Path) -> None:
    config = _config(tmp_path)
    saved = _persist_session(config, _fake_client(dict(SESSION)), None)
    assert saved == ("sid-synthetic", "ecode-synthetic")
    first = (tmp_path / SESSION_FILE).stat().st_mtime_ns
    assert _persist_session(config, _fake_client(dict(SESSION)), saved) == saved
    assert (tmp_path / SESSION_FILE).stat().st_mtime_ns == first  # unchanged: not rewritten
    new = {"sid": "sid-2", "ecode": "ecode-2"}
    assert _persist_session(config, _fake_client(new), saved) == ("sid-2", "ecode-2")
    assert load_session(tmp_path, "a@example.org", "dev1").sid == "sid-2"  # type: ignore[union-attr]


def test_persist_skips_without_state_dir_or_session(tmp_path: Path) -> None:
    no_dir = BridgeConfig(username="a@example.org", device_id="dev1")
    assert _persist_session(no_dir, _fake_client(dict(SESSION)), None) is None
    empty = _fake_client({"sid": None, "ecode": None})
    assert _persist_session(_config(tmp_path), empty, None) is None
    assert not (tmp_path / SESSION_FILE).exists()


def test_persist_retries_after_a_failed_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _config(tmp_path)
    monkeypatch.setattr(bridge_daemon, "save_session", lambda *a, **k: False)
    assert _persist_session(config, _fake_client(dict(SESSION)), None) is None
    monkeypatch.undo()
    assert _persist_session(config, _fake_client(dict(SESSION)), None) is not None


# --- configuration ----------------------------------------------------------------------------


def _args() -> SimpleNamespace:
    return SimpleNamespace()


def test_config_state_dir_follows_the_options_file(tmp_path: Path) -> None:
    opts = tmp_path / "options.json"
    opts.write_text(
        json.dumps(
            {
                "username": "a@example.org",
                "password": "pw",
                "sign_key": "sk",
                "ch_key": "ck",
                "device_id": "dev1",
            }
        ),
        encoding="utf-8",
    )
    config = load_bridge_config(_args(), opts)
    assert config.state_dir == tmp_path.resolve()
    assert config.device_id == "dev1"  # an explicit device id is kept
    assert config.device_label == "danfoss2mqtt"


def test_config_without_credentials_has_no_state_dir(tmp_path: Path) -> None:
    opts = tmp_path / "options.json"
    opts.write_text("{}", encoding="utf-8")
    assert load_bridge_config(_args(), opts).state_dir is None


# --- the device label sent at login ----------------------------------------------------------


class _Stop(Exception):
    pass


def _captured_login_params(monkeypatch: pytest.MonkeyPatch, **kwargs: Any) -> dict[str, Any]:
    seen: dict[str, Any] = {}

    def _fake_build(params: dict[str, Any], *_a: Any, **_k: Any) -> dict[str, Any]:
        seen.update(params)
        raise _Stop

    monkeypatch.setattr(tuya_http, "build_request_body", _fake_build)
    with pytest.raises(_Stop):
        tuya_http.login("a@example.org", "pw", "33", "sign", "dev1", "ch", **kwargs)
    return seen


def test_login_sends_the_device_label_as_platform(monkeypatch: pytest.MonkeyPatch) -> None:
    params = _captured_login_params(monkeypatch, device_label="danfoss2mqtt")
    assert params["platform"] == "danfoss2mqtt"


def test_login_without_label_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    assert "platform" not in _captured_login_params(monkeypatch)


def test_platform_is_not_signed() -> None:
    from pydanfoss_cloud._tuya.sign import SIGN_WHITELIST

    assert "platform" not in SIGN_WHITELIST


def test_client_forwards_the_label_to_login(monkeypatch: pytest.MonkeyPatch) -> None:
    from pydanfoss_cloud import client as client_mod

    captured: dict[str, Any] = {}

    def _fake_login(*args: Any, **kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        return {}

    monkeypatch.setattr(client_mod, "login", _fake_login)
    CloudClient(
        "a@example.org", "pw", "33", "sign", "dev1", "ch", device_label="danfoss2mqtt"
    )._login_sync()
    assert captured["device_label"] == "danfoss2mqtt"
