from __future__ import annotations

import asyncio
import os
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

        acquired = await client.call_tool("lock_ops", {"key": "stdio"})
        assert acquired.structured_content["success"] is True
        listed = await client.call_tool("lock_ops", {"op": "list-owned", "owned": True})
        assert listed.structured_content["keys"] == ["stdio"]
        released = await client.call_tool("lock_ops", {"op": "release-owned", "owned": True})
        assert released.structured_content["released"] is True
        missing = await client.call_tool("lock_ops", {})
        assert missing.structured_content["success"] is False
        assert missing.structured_content["error"] == "key_required"


@pytest.mark.parametrize(
    ("command", "args", "mode"),
    [
        (sys.executable, ["-m", "lockops_mcp"], "auto"),
        ("lockops-mcp", [], "legacy"),
    ],
)
def test_packaged_stdio_entrypoints(
    command: str, args: list[str], mode: str, tmp_path: Path
) -> None:
    run(_exercise(command, args, tmp_path, mode))
