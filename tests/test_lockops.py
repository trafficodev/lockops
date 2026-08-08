from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import lockops


def run(coro):
    return asyncio.run(coro)


def owner(session: str = "session-a") -> dict[str, str]:
    return {
        "principal_extension_id": "test",
        "app_session_id": session,
        "cwd": "/repo",
    }


def test_atomic_multi_key_and_owner_lifecycle(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="", keys=["a", "b"], owner=owner()))
    assert acquired["success"] is True
    assert run(lockops.lock_ops(key="", op="list_owned", owner=owner()))["keys"] == ["a", "b"]
    reattached = run(lockops.lock_ops(key="", keys=["a", "b"], op="reattach", owner=owner()))
    assert reattached["holder_token"] == acquired["holder_token"]
    released = run(lockops.lock_ops(key="", op="release_owned", owned=True, owner=owner()))
    assert released == {"success": True, "released": True, "key": "a", "keys": ["a", "b"]}


def test_competing_process_observes_same_lock(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="shared", owner=owner()))
    code = """
import asyncio, json, os
from pathlib import Path
import lockops
lockops.configure_store_root(lambda: Path(os.environ['LOCKOPS_TEST_ROOT']))
print(json.dumps(asyncio.run(lockops.lock_ops(key='shared'))))
"""
    env = {**os.environ, "LOCKOPS_TEST_ROOT": str(tmp_path)}
    child = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True
    )
    assert json.loads(child.stdout)["error"] == "locked"
    run(lockops.lock_ops(key="shared", release=True, holder_token=acquired["holder_token"]))


def test_calls_from_independent_event_loops_share_the_store(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="cross-loop", owner=owner()))

    validated = run(
        lockops.lock_ops(key="cross-loop", op="validate", holder_token=acquired["holder_token"])
    )
    assert validated["success"] is True
    assert validated["key"] == "cross-loop"
    assert validated["holder_token"] == acquired["holder_token"]
    assert run(
        lockops.lock_ops(key="cross-loop", release=True, holder_token=acquired["holder_token"])
    )["released"] is True


def test_legacy_json_migrates_once(tmp_path: Path) -> None:
    coordination = tmp_path / "coordination"
    coordination.mkdir()
    legacy = {
        "schema_version": 1,
        "locks": {
            "legacy": {
                "holder_token": "token",
                "expires_at": 4102444800.0,
                "owner": owner(),
                "created_at": 1.0,
                "renewed_at": 1.0,
                "created_at_epoch": 1.0,
                "renewed_at_epoch": 1.0,
            }
        },
    }
    (coordination / "locks.json").write_text(json.dumps(legacy), encoding="utf-8")
    lockops.configure_store_root(lambda: tmp_path)
    assert run(lockops.lock_ops(key="legacy", op="validate", holder_token="token"))["success"] is True
    run(lockops.lock_ops(key="legacy", release=True, holder_token="token"))
    assert run(lockops.lock_ops(key="legacy", op="validate", holder_token="token"))["error"] == "not_locked"


def test_public_mcp_uses_configured_store_and_automatic_owner(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("LOCKOPS_HOME", str(tmp_path))
    monkeypatch.setenv("LOCKOPS_OWNER_ID", "mcp-owner")
    from lockops_mcp import server as mcp_server

    lockops.configure_store_root(mcp_server._store_root)
    acquired = run(mcp_server.lock_ops(key="mcp-key"))
    assert acquired.success is True
    assert run(mcp_server.lock_ops(op="list-owned", owned=True)).keys == ["mcp-key"]
