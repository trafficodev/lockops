from __future__ import annotations

import asyncio
import json
import threading
from pathlib import Path

import pytest

import lockops


def run(coro):
    return asyncio.run(coro)


def owner(session: str = "session-a", *, provider: str = "codex") -> dict[str, str]:
    return {
        "principal_extension_id": "test",
        "app_session_id": session,
        "cwd": "/repo",
        "provider_id": provider,
    }


def test_input_normalization_and_validation(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="ignored", keys=[" a ", "", "a", "b"], owner=owner()))
    assert acquired["keys"] == ["a", "b"]
    assert run(lockops.lock_ops(key="", keys=[]))["error"] == "key_required"
    assert run(lockops.lock_ops(key="a", op="unknown"))["error"] == "invalid_op"
    assert run(lockops.lock_ops(key="c", timeout_seconds="bad"))["error"] == "invalid_timeout_seconds"
    assert run(lockops.lock_ops(key="c", lease_seconds=0))["error"] == "invalid_lease_seconds"


def test_lease_bounds_and_locked_response_do_not_leak_token(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    minimum = run(lockops.lock_ops(key="minimum", lease_seconds=0.1, owner=owner()))
    maximum = run(lockops.lock_ops(key="maximum", lease_seconds=10_000, owner=owner()))
    blocked = run(lockops.lock_ops(key="minimum", owner=owner("other")))
    assert 3 <= minimum["expires_in_seconds"] <= 5
    assert 898 <= maximum["expires_in_seconds"] <= 900
    assert blocked["error"] == "locked"
    assert "holder_token" not in blocked
    assert blocked["holder"]["owner"]["app_session_id"] == "session-a"


def test_validate_and_release_failure_modes(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="held", owner=owner()))
    assert run(lockops.lock_ops(key="held", op="validate"))["error"] == "holder_token_required"
    assert run(lockops.lock_ops(key="held", op="validate", holder_token="wrong"))["error"] == "invalid_holder_token"
    assert run(lockops.lock_ops(key="missing", op="validate", holder_token="wrong"))["error"] == "not_locked"
    assert run(lockops.lock_ops(key="held", release=True))["error"] == "holder_token_required"
    assert run(lockops.lock_ops(key="held", release=True, holder_token="wrong"))["error"] == "invalid_holder_token"
    released = run(lockops.lock_ops(key="held", release=True, holder_token=acquired["holder_token"]))
    assert released["released"] is True
    repeated = run(lockops.lock_ops(key="held", release=True, holder_token=acquired["holder_token"]))
    assert repeated == {"success": True, "released": False, "key": "held", "keys": ["held"]}


def test_multi_key_timeout_is_atomic_and_reports_every_blocker(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    first = run(lockops.lock_ops(key="a", owner=owner("first")))
    second = run(lockops.lock_ops(key="c", owner=owner("second")))
    timed_out = run(lockops.lock_ops(key="", keys=["a", "b", "c"], timeout_seconds=0))
    assert timed_out["error"] == "timeout"
    assert timed_out["blocked_keys"] == ["a", "c"]
    assert timed_out["locked_keys"] == []
    probe = run(lockops.lock_ops(key="b", timeout_seconds=0))
    assert probe["success"] is True
    for key, token in (("a", first["holder_token"]), ("c", second["holder_token"]), ("b", probe["holder_token"])):
        run(lockops.lock_ops(key=key, release=True, holder_token=token))


def test_multi_key_waits_then_acquires_all(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    blocker = run(lockops.lock_ops(key="b", owner=owner("blocker")))

    async def scenario() -> dict:
        task = asyncio.create_task(
            lockops.lock_ops(key="", keys=["a", "b"], timeout_seconds=2, owner=owner())
        )
        await asyncio.sleep(0.15)
        await lockops.lock_ops(key="b", release=True, holder_token=blocker["holder_token"])
        return await task

    acquired = run(scenario())
    assert acquired["success"] is True
    assert acquired["waited"] is True
    assert acquired["waited_keys"] == ["b"]
    assert acquired["keys"] == ["a", "b"]


def test_owner_operations_enforce_full_identity_and_provider(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="owned", owner=owner()))
    assert run(lockops.lock_ops(key="", op="list_owned"))["error"] == "owner_required"
    assert run(lockops.lock_ops(key="", op="list_owned", owner=owner("other")))["keys"] == []
    assert run(lockops.lock_ops(key="owned", op="reattach", owner=owner(provider="claude")))["error"] == "locked"
    assert run(lockops.lock_ops(key="missing", op="reattach", owner=owner()))["error"] == "not_locked"
    assert run(lockops.lock_ops(key="owned", op="renew", owner=owner("other")))["error"] == "not_lock_owner"
    renewed = run(lockops.lock_ops(key="owned", op="renew", owner=owner(), lease_seconds=30))
    assert renewed["holder_token"] == acquired["holder_token"]


def test_release_owned_refuses_mixed_ownership_atomically(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    own = run(lockops.lock_ops(key="own", owner=owner()))
    foreign = run(lockops.lock_ops(key="foreign", owner=owner("foreign")))
    denied = run(
        lockops.lock_ops(key="", keys=["own", "foreign"], op="release_owned", owner=owner())
    )
    assert denied == {"success": False, "error": "not_lock_owner", "blocked_keys": ["foreign"]}
    assert run(lockops.lock_ops(key="own", op="validate", holder_token=own["holder_token"]))["success"] is True
    assert run(lockops.lock_ops(key="foreign", op="validate", holder_token=foreign["holder_token"]))["success"] is True


def test_simultaneous_threads_have_exactly_one_winner(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    barrier = threading.Barrier(3)
    results: list[dict] = []

    def contender() -> None:
        barrier.wait()
        results.append(run(lockops.lock_ops(key="race", timeout_seconds=0)))

    threads = [threading.Thread(target=contender) for _ in range(2)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join()
    assert sum(result["success"] is True for result in results) == 1
    assert sorted(result.get("error", "") for result in results) == ["", "timeout"]


@pytest.mark.parametrize(
    "legacy",
    ["{", json.dumps({"schema_version": 2, "locks": {}}), json.dumps({"schema_version": 1, "locks": []})],
)
def test_malformed_legacy_stores_fail_closed(tmp_path: Path, legacy: str) -> None:
    coordination = tmp_path / "coordination"
    coordination.mkdir()
    (coordination / "locks.json").write_text(legacy, encoding="utf-8")
    lockops.configure_store_root(lambda: tmp_path)
    with pytest.raises(RuntimeError):
        run(lockops.lock_ops(key="safe"))


def test_sqlite_symlink_is_rejected(tmp_path: Path) -> None:
    coordination = tmp_path / "coordination"
    coordination.mkdir()
    target = tmp_path / "elsewhere.sqlite3"
    target.touch()
    (coordination / "locks.sqlite3").symlink_to(target)
    lockops.configure_store_root(lambda: tmp_path)
    with pytest.raises(RuntimeError, match="not a regular file"):
        run(lockops.lock_ops(key="safe"))
