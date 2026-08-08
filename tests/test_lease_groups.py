from __future__ import annotations

import asyncio
import sqlite3
import threading
from pathlib import Path

import pytest
from hypothesis import settings
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

import lockops


def run(coro):
    return asyncio.run(coro)


def owner(session: str) -> dict[str, str]:
    return {
        "principal_extension_id": "test",
        "app_session_id": session,
        "cwd": "/repo",
        "provider_id": "codex",
    }


def test_blocked_batch_never_grants_available_keys(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    blocker = run(lockops.lock_ops(key="b", owner=owner("blocker")))
    timed_out = run(
        lockops.lock_ops(key="", keys=["c", "a", "b"], timeout_seconds=0, owner=owner("batch"))
    )
    assert timed_out["error"] == "timeout"
    assert timed_out["keys"] == ["a", "b", "c"]
    assert timed_out["locked_keys"] == []
    assert "holder_token" not in timed_out
    assert run(lockops.lock_ops(key="a", timeout_seconds=0))["success"] is True
    assert run(lockops.lock_ops(key="c", timeout_seconds=0))["success"] is True
    assert run(lockops.lock_ops(key="b", op="validate", holder_token=blocker["holder_token"]))["success"] is True


def test_mid_batch_storage_error_rolls_back_every_insert(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    seed = run(lockops.lock_ops(key="seed"))
    run(lockops.lock_ops(key="seed", release=True, holder_token=seed["holder_token"]))
    database = tmp_path / "coordination" / "locks.sqlite3"
    with sqlite3.connect(database) as connection:
        connection.execute(
            "CREATE TRIGGER abort_second BEFORE INSERT ON locks "
            "WHEN NEW.key = 'b' BEGIN SELECT RAISE(ABORT, 'injected'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="injected"):
        run(lockops.lock_ops(key="", keys=["a", "b", "c"], timeout_seconds=0))
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT key FROM locks ORDER BY key").fetchall() == []


def test_cancelled_database_wait_cannot_create_hidden_group(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    seed = run(lockops.lock_ops(key="seed"))
    run(lockops.lock_ops(key="seed", release=True, holder_token=seed["holder_token"]))
    database = tmp_path / "coordination" / "locks.sqlite3"
    gate = sqlite3.connect(database, isolation_level=None)
    gate.execute("BEGIN IMMEDIATE")

    async def scenario() -> None:
        task = asyncio.create_task(
            lockops.lock_ops(key="", keys=["a", "b"], timeout_seconds=1, owner=owner("cancelled"))
        )
        await asyncio.sleep(0)
        task.cancel()
        gate.commit()
        with pytest.raises(asyncio.CancelledError):
            await task

    try:
        run(scenario())
    finally:
        gate.close()
    assert run(lockops.lock_ops(key="a", timeout_seconds=0))["success"] is True
    assert run(lockops.lock_ops(key="b", timeout_seconds=0))["success"] is True


def test_inverse_order_overlapping_batches_never_split_or_deadlock(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    barrier = threading.Barrier(3)
    results: list[dict] = []

    def contender(keys: list[str], session: str) -> None:
        barrier.wait()
        results.append(run(lockops.lock_ops(key="", keys=keys, timeout_seconds=0, owner=owner(session))))

    threads = [
        threading.Thread(target=contender, args=(["a", "b"], "first")),
        threading.Thread(target=contender, args=(["b", "a"], "second")),
    ]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=2)
        assert not thread.is_alive()
    assert sum(result["success"] is True for result in results) == 1
    winner = next(result for result in results if result["success"] is True)
    assert winner["keys"] == ["a", "b"]
    assert run(lockops.lock_ops(key="a", op="validate", holder_token=winner["holder_token"]))["success"] is True
    assert run(lockops.lock_ops(key="b", op="validate", holder_token=winner["holder_token"]))["success"] is True


def test_success_normalizes_one_group_token_and_reattaches_whole_group(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(
        lockops.lock_ops(key="ignored", keys=[" c ", "a", "b", "a"], owner=owner("group"))
    )
    assert acquired["keys"] == ["a", "b", "c"]
    assert acquired["holder_token"]
    reattached = run(lockops.lock_ops(key="b", op="reattach", owner=owner("group")))
    assert reattached["keys"] == ["a", "b", "c"]
    assert reattached["holder_token"] == acquired["holder_token"]


def test_renew_and_release_expand_to_complete_group_atomically(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    acquired = run(lockops.lock_ops(key="", keys=["a", "b", "c"], lease_seconds=5, owner=owner("group")))
    renewed = run(
        lockops.lock_ops(key="b", op="renew", holder_token=acquired["holder_token"], lease_seconds=30)
    )
    assert renewed["keys"] == ["a", "b", "c"]
    assert renewed["holder_token"] == acquired["holder_token"]
    for key in renewed["keys"]:
        assert run(lockops.lock_ops(key=key, op="validate", holder_token=acquired["holder_token"]))["expires_in_seconds"] >= 28
    released = run(lockops.lock_ops(key="a", release=True, holder_token=acquired["holder_token"]))
    assert released == {"success": True, "released": True, "key": "a", "keys": ["a", "b", "c"]}
    repeated = run(lockops.lock_ops(key="a", release=True, holder_token=acquired["holder_token"]))
    assert repeated["success"] is True
    assert repeated["released"] is False
    for key in ["a", "b", "c"]:
        assert run(lockops.lock_ops(key=key, op="validate", holder_token=acquired["holder_token"]))["error"] == "not_locked"


def test_failed_batch_renew_or_release_changes_none_of_the_group(tmp_path: Path) -> None:
    lockops.configure_store_root(lambda: tmp_path)
    group = run(lockops.lock_ops(key="", keys=["a", "b"], lease_seconds=5))
    foreign = run(lockops.lock_ops(key="foreign", lease_seconds=5))
    denied_renew = run(
        lockops.lock_ops(
            key="",
            keys=["a", "foreign"],
            op="renew",
            holder_token=group["holder_token"],
            lease_seconds=30,
        )
    )
    assert denied_renew["error"] == "invalid_holder_token"
    for key in ["a", "b"]:
        validated = run(lockops.lock_ops(key=key, op="validate", holder_token=group["holder_token"]))
        assert validated["success"] is True
        assert validated["expires_in_seconds"] <= 5
    denied_release = run(
        lockops.lock_ops(
            key="", keys=["a", "missing"], release=True, holder_token=group["holder_token"]
        )
    )
    assert denied_release["error"] == "not_locked"
    for key in ["a", "b"]:
        assert run(lockops.lock_ops(key=key, op="validate", holder_token=group["holder_token"]))["success"] is True
    assert run(lockops.lock_ops(key="foreign", op="validate", holder_token=foreign["holder_token"]))["success"] is True


class LeaseStateMachine(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        import tempfile

        self._temporary = tempfile.TemporaryDirectory()
        self.root = Path(self._temporary.name)
        lockops.configure_store_root(lambda: self.root)
        self.groups: dict[str, tuple[list[str], str]] = {}
        self.next_group = 0

    def teardown(self) -> None:
        self._temporary.cleanup()

    @rule()
    def acquire_available_group(self) -> None:
        index = self.next_group
        self.next_group += 1
        keys = [f"group-{index}-b", f"group-{index}-a"]
        result = run(lockops.lock_ops(key="", keys=keys, timeout_seconds=0, owner=owner(f"owner-{index}")))
        assert result["success"] is True
        self.groups[f"owner-{index}"] = (result["keys"], result["holder_token"])

    @rule()
    def timeout_overlap(self) -> None:
        if not self.groups:
            return
        keys, _ = next(iter(self.groups.values()))
        result = run(lockops.lock_ops(key="", keys=[keys[0], "free"], timeout_seconds=0))
        assert result["error"] == "timeout"
        probe = run(lockops.lock_ops(key="free", timeout_seconds=0))
        assert probe["success"] is True
        run(lockops.lock_ops(key="free", release=True, holder_token=probe["holder_token"]))

    @rule()
    def cancel_waiting_batch(self) -> None:
        if not self.groups:
            return
        keys, _ = next(iter(self.groups.values()))

        async def scenario() -> None:
            task = asyncio.create_task(
                lockops.lock_ops(key="", keys=[keys[0], "cancel-free"], timeout_seconds=1)
            )
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        run(scenario())
        probe = run(lockops.lock_ops(key="cancel-free", timeout_seconds=0))
        assert probe["success"] is True
        run(lockops.lock_ops(key="cancel-free", release=True, holder_token=probe["holder_token"]))

    @rule()
    def reopen_store(self) -> None:
        lockops.configure_store_root(lambda: self.root)

    @rule()
    def renew_group(self) -> None:
        if not self.groups:
            return
        keys, token = next(iter(self.groups.values()))
        result = run(lockops.lock_ops(key=keys[-1], op="renew", holder_token=token, lease_seconds=30))
        assert result["keys"] == keys

    @rule()
    def release_group(self) -> None:
        if not self.groups:
            return
        name = next(iter(self.groups))
        keys, token = self.groups.pop(name)
        result = run(lockops.lock_ops(key=keys[0], release=True, holder_token=token))
        assert result["keys"] == keys

    @invariant()
    def every_lock_is_discoverable_as_a_complete_group(self) -> None:
        for session, (keys, token) in self.groups.items():
            listed = run(lockops.lock_ops(key="", op="list_owned", owner=owner(session)))
            assert listed["keys"] == keys
            reattached = run(lockops.lock_ops(key=keys[0], op="reattach", owner=owner(session)))
            assert reattached["keys"] == keys
            assert reattached["holder_token"] == token


TestLeaseStateMachine = LeaseStateMachine.TestCase
TestLeaseStateMachine.settings = settings(max_examples=3, stateful_step_count=6, deadline=None)
