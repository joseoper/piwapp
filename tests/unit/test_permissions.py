"""Sensitive files must stay 0600: auth, Signal keys and the SQLite archive."""

from __future__ import annotations

from pathlib import Path

from piwapp.auth.creds import AuthenticationCreds
from piwapp.client import Client
from piwapp.config import ConnectionConfig
from piwapp.mcp_server import _save_creds
from piwapp.store.sqlite_store import SqliteStore


def _mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


def test_signal_keys_are_600(tmp_path: Path) -> None:
    keys = tmp_path / "account.json.keys"
    client = Client(AuthenticationCreds.initial(), ConnectionConfig(), keys_path=keys)

    client._save_keys()
    assert keys.exists()
    assert _mode(keys) == 0o600

    keys.chmod(0o644)  # simulate a file left behind by older code
    client._save_keys()
    assert _mode(keys) == 0o600


def test_mcp_creds_are_600(tmp_path: Path) -> None:
    path = tmp_path / "account.json"
    _save_creds(path, AuthenticationCreds.initial())
    assert _mode(path) == 0o600


def test_sqlite_archive_is_600(tmp_path: Path) -> None:
    path = tmp_path / "account.json.db"
    path.write_text("")
    path.chmod(0o644)

    store = SqliteStore(str(path))
    try:
        assert _mode(path) == 0o600
    finally:
        store._db.close()
