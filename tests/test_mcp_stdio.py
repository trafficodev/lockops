from __future__ import annotations

import asyncio
import os
import sqlite3
import sys
from pathlib import Path

import pytest
from mcp import Client
from mcp.client.stdio import StdioServerParameters, stdio_client


def run(coro):
    return asyncio.run(coro)


async def _exercise(command: str, args: list[str], home: Path, mode: str) -> None:
    parameters = StdioServerParameters(
        command=command,
        args=args,
        env={
            **os.environ,
            "LOCKOPS_HOME": str(home),
            "LOCKOPS_OWNER_ID": "stdio-owner",
            "LOCKOPS_CWD": "/repo",
        },
    )
    async with Client(stdio_client(parameters), raise_exceptions=True, mode=mode) as client:
        tools = await client.list_tools()
        assert [tool.name for tool in tools.tools] == ["lock_ops"]
        schema = tools.tools[0].input_schema
        assert {"key", "keys", "op", "owned", "holder_token"}.issubset(schema["properties"])
        assert "Multi-key acquisition is atomic" in (tools.tools[0].description or "")

        acquired = await client.call_tool("lock_ops", {"keys": ["stdio-b", "stdio-a"]})
        assert acquired.structured_content["success"] is True
        assert acquired.structured_content["keys"] == ["stdio-a", "stdio-b"]
        assert acquired.structured_content["holder_token"]
        listed = await client.call_tool("lock_ops", {"op": "list-owned", "owned": True})
        assert listed.structured_content["keys"] == ["stdio-a", "stdio-b"]
        released = await client.call_tool("lock_ops", {"op": "release-owned", "owned": True})
        assert released.structured_content["released"] is True
        missing = await client.call_tool("lock_ops", {})
        assert missing.structured_content["success"] is False
        assert missing.structured_content["error"] == "key_required"


@pytest.mark.parametrize(
    ("command", "args", "mode"),
    [
        (sys.executable, ["-m", "lockops_mcp"], "auto"),
        (str(Path(sys.executable).with_name("lockops-mcp")), [], "legacy"),
    ],
)
def test_packaged_stdio_entrypoints(
    command: str, args: list[str], mode: str, tmp_path: Path
) -> None:
    run(_exercise(command, args, tmp_path, mode))


async def _restart_round_trip(home: Path) -> None:
    parameters = StdioServerParameters(
        command=sys.executable,
        args=["-m", "lockops_mcp"],
        env={
            **os.environ,
            "LOCKOPS_HOME": str(home),
            "LOCKOPS_OWNER_ID": "restart-owner",
            "LOCKOPS_CWD": "/repo",
        },
    )
    async with Client(stdio_client(parameters), raise_exceptions=True, mode="auto") as first:
        acquired = await first.call_tool("lock_ops", {"keys": ["restart-b", "restart-a"]})
        token = acquired.structured_content["holder_token"]
        expired = await first.call_tool("lock_ops", {"keys": ["expired-b", "expired-a"]})
        expired_token = expired.structured_content["holder_token"]

    with sqlite3.connect(home / "coordination" / "locks.sqlite3") as connection:
        connection.execute("UPDATE locks SET expires_at = 0 WHERE holder_token = ?", (expired_token,))

    async with Client(stdio_client(parameters), raise_exceptions=True, mode="auto") as second:
        listed = await second.call_tool("lock_ops", {"op": "list-owned", "owned": True})
        assert listed.structured_content["keys"] == ["restart-a", "restart-b"]
        reattached = await second.call_tool("lock_ops", {"key": "restart-a", "op": "reattach"})
        assert reattached.structured_content["keys"] == ["restart-a", "restart-b"]
        assert reattached.structured_content["holder_token"] == token
        released = await second.call_tool(
            "lock_ops", {"key": "restart-a", "release": True, "holder_token": token}
        )
        assert released.structured_content["keys"] == ["restart-a", "restart-b"]


def test_new_mcp_process_reattaches_active_group(tmp_path: Path) -> None:
    run(_restart_round_trip(tmp_path))
