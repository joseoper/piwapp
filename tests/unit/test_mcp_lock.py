"""Single-instance lock: only one MCP process may own the WhatsApp session."""

from __future__ import annotations

import os

import pytest

from piwapp import mcp_server

fcntl = pytest.importorskip("fcntl")


def test_second_instance_cannot_take_the_lock(tmp_path) -> None:
    lock_path = tmp_path / "account.json.lock"

    first, holder = mcp_server._acquire_singleton_lock(lock_path)
    assert first not in (None, True)
    assert holder is None

    second, holder = mcp_server._acquire_singleton_lock(lock_path)
    assert second is None
    assert holder == str(os.getpid())

    path = lock_path
    assert path.stat().st_mode & 0o777 == 0o600

    fcntl.flock(first.fileno(), fcntl.LOCK_UN)
    first.close()
    third, _ = mcp_server._acquire_singleton_lock(lock_path)
    assert third not in (None, True)
    third.close()
