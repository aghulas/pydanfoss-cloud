"""The app-wide keys of the Danfoss Ally app, derived instead of typed by hand.

Same values and functions as ``install_material.py`` of ``ha-danfoss-ally``, whose
``docs/install-material.md`` explains where they come from:

- ``ch_key`` is computed from public constants of the app;
- ``sign_key`` is the same string for every install of a given app build. Its two secret parts are
  the app's own, shipped inside the public APK, not a user's;
- ``device_id`` is drawn by each client, once, and kept.

They belong to the app version of ``_tuya.http.DEFAULT_APP_VERSION``. A later build may change the
two secret parts: a key typed by the user is for that case.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets

from ._tuya.http import DEFAULT_CLIENT_ID

APP_PACKAGE = "com.danfoss.ally"
# SHA-256 fingerprint of the APK signing certificate (public: printed by `keytool -printcert`).
APP_CERT_SHA256 = (
    "80:22:ED:3D:A7:B7:13:A0:8D:37:C9:2B:DF:ED:02:4F:"
    "4D:96:FF:39:2D:DB:CD:7D:1A:D3:FD:91:E5:5E:11:52"
)
_APP_SECRET_1 = "hnvkc7huwhydtdcxdj9qttxuanutcxjw"
_APP_SECRET_2 = "nna5cyg4gqkf8frwkcte3pf4s8m4rj9w"

DEVICE_ID_LENGTH = 44


def derive_ch_key(
    client_id: str = DEFAULT_CLIENT_ID,
    package: str = APP_PACKAGE,
    cert_sha256: str = APP_CERT_SHA256,
) -> str:
    """Return the 8-hex channel key the cloud expects for this app."""
    msg = f"{package}_{cert_sha256}".encode()
    return hmac.new(client_id.encode(), msg, hashlib.sha256).hexdigest()[8:16]


def app_sign_key() -> str:
    """Return the app-wide request-signing key. Never log it."""
    return f"{APP_PACKAGE}_{APP_CERT_SHA256}_{_APP_SECRET_1}_{_APP_SECRET_2}"


def generate_device_id() -> str:
    """Return a fresh 44-hex ``deviceId``. Generate once per client and persist it."""
    return secrets.token_hex(DEVICE_ID_LENGTH // 2)


def app_install_material() -> dict[str, str]:
    """Return ``{sign_key, device_id, ch_key}`` for a NEW client (fresh deviceId)."""
    return {
        "sign_key": app_sign_key(),
        "device_id": generate_device_id(),
        "ch_key": derive_ch_key(),
    }
