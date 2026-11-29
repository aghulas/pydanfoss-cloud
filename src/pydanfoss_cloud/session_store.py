"""Persist the cloud session of a long-running client across restarts.

Every full login to the Danfoss account makes the Danfoss app push a "new device logged in" notice
to the owner's phone. A daemon that logs in again at each restart (options change, update, backup)
therefore spams the owner. This keeps ``sid`` / ``ecode`` (and the ``uid`` / ``partnerIdentity``
that the cloud-MQTT link needs) in ``state_dir/session.json`` (0600) so a restart reuses the session
and a login only happens when the cloud refuses it.

The file holds SECRETS (the session token): it lives in the daemon's private state directory next
to ``device_id``, is written atomically with mode 0600, and its content is never logged. A stored
session is only reused for the same account and the same ``deviceId`` (a fingerprint of both);
otherwise, or if the file is unreadable, it is ignored and a normal login follows.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

SESSION_FILE = "session.json"
_FORMAT = 1


@dataclass(frozen=True)
class StoredSession:
    """Session material to hand back to ``CloudClient``."""

    sid: str
    ecode: str
    uid: str | None = None
    partner_identity: str | None = None


def fingerprint(username: str, device_id: str) -> str:
    """Identify the account + installation a session belongs to, without storing either."""
    digest = hashlib.sha256(f"{username.strip().lower()}\0{device_id}".encode()).hexdigest()
    return digest[:24]


def load_session(state_dir: Path, username: str, device_id: str) -> StoredSession | None:
    """Return the stored session if it exists and belongs to this account/deviceId, else None."""
    try:
        raw = json.loads((state_dir / SESSION_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(raw, dict) or raw.get("format") != _FORMAT:
        return None
    if raw.get("fingerprint") != fingerprint(username, device_id):
        return None
    sid, ecode = raw.get("sid"), raw.get("ecode")
    if not (isinstance(sid, str) and sid and isinstance(ecode, str) and ecode):
        return None
    uid, partner = raw.get("uid"), raw.get("partner_identity")
    return StoredSession(
        sid=sid,
        ecode=ecode,
        uid=uid if isinstance(uid, str) and uid else None,
        partner_identity=partner if isinstance(partner, str) and partner else None,
    )


def save_session(
    state_dir: Path,
    username: str,
    device_id: str,
    session: dict[str, str | None],
    identity: dict[str, str | None],
) -> bool:
    """Write the session atomically (0600). Returns False, never raises, when it cannot."""
    sid, ecode = session.get("sid"), session.get("ecode")
    if not (sid and ecode):
        return False
    payload = {
        "format": _FORMAT,
        "fingerprint": fingerprint(username, device_id),
        "sid": sid,
        "ecode": ecode,
        "uid": identity.get("uid"),
        "partner_identity": identity.get("partner_identity"),
    }
    tmp_name: str | None = None
    try:
        state_dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=state_dir, prefix=".session.", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle)
        os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, state_dir / SESSION_FILE)
        tmp_name = None
        return True
    except OSError:
        return False
    finally:
        if tmp_name is not None:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
