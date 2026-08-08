from __future__ import annotations

import os
import secrets
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP

from lockops import configure_store_root, lock_ops as execute_lock_ops

_PROCESS_IDENTITY = secrets.token_urlsafe(24)


def _store_root() -> Path:
    configured = os.environ.get("LOCKOPS_HOME", "").strip()
    return Path(configured).expanduser() if configured else Path.home() / ".lockops"


def _owner() -> dict[str, str]:
    return {
        "principal_extension_id": os.environ.get("LOCKOPS_PRINCIPAL", "").strip() or "lockops-mcp",
        "app_session_id": os.environ.get("LOCKOPS_OWNER_ID", "").strip() or _PROCESS_IDENTITY,
        "cwd": os.environ.get("LOCKOPS_CWD", "").strip() or os.getcwd(),
        "provider_id": os.environ.get("LOCKOPS_PROVIDER_ID", "").strip(),
        "source": "lockops_mcp",
        "pid": str(os.getpid()),
    }


configure_store_root(_store_root)
mcp = FastMCP("lockops")


@mcp.tool()
async def lock_ops(
    key: str = "",
    keys: list[str] | None = None,
    release: bool = False,
    holder_token: str = "",
    timeout_seconds: float | int | None = None,
    lease_seconds: float | int | None = None,
    op: str = "",
    renew: bool = False,
    validate: bool = False,
    reattach: bool = False,
    owned: bool = False,
) -> dict[str, Any]:
    normalized_keys = [str(item).strip() for item in keys or [] if str(item).strip()]
    normalized_op = op.strip().lower().replace("-", "_")
    if not key.strip() and not normalized_keys and not owned and normalized_op not in {"list_owned", "release_owned"}:
        return {"success": False, "error": "key_required"}
    return await execute_lock_ops(
        key=key.strip(),
        keys=normalized_keys or None,
        release=release,
        holder_token=holder_token,
        timeout_seconds=timeout_seconds,
        lease_seconds=lease_seconds,
        op=normalized_op,
        renew=renew,
        validate=validate,
        reattach=reattach,
        owned=owned,
        owner=_owner(),
    )


def main() -> None:
    mcp.run(transport="stdio")
