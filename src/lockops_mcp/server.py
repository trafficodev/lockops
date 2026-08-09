from __future__ import annotations

import os
import secrets
from pathlib import Path
from typing import Any

try:
    from mcp.server import MCPServer
except ImportError:
    from mcp.server.fastmcp import FastMCP as MCPServer
from pydantic import BaseModel, ConfigDict, Field

from lockops import LOCK_OPS_DESCRIPTION, configure_store_root, lock_ops as execute_lock_ops

_PROCESS_IDENTITY = secrets.token_urlsafe(24)


class Owner(BaseModel):
    model_config = ConfigDict(extra="forbid")

    principal_extension_id: str | None = None
    app_session_id: str | None = None
    cwd: str | None = None
    provider_id: str | None = None
    source: str | None = None
    pid: str | None = None


class Holder(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner: Owner
    created_at: float
    renewed_at: float
    age_seconds: float
    renewed_age_seconds: float


class OwnedLock(BaseModel):
    model_config = ConfigDict(extra="forbid")

    key: str
    expires_in_seconds: int
    holder: Holder


class LockResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    success: bool
    error: str | None = None
    key: str | None = None
    keys: list[str] | None = None
    holder_token: str | None = None
    holder_tokens_by_key: dict[str, str] | None = None
    expires_in_seconds: int | None = None
    waited: bool | None = None
    waited_seconds: float | None = None
    waited_keys: list[str] | None = None
    locked_keys: list[str] | None = None
    blocked_keys: list[str] | None = None
    released: bool | None = None
    locks: list[OwnedLock] | None = None
    holder: Holder | None = None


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
mcp = MCPServer("lockops")


@mcp.tool(description=LOCK_OPS_DESCRIPTION)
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
) -> LockResult:
    normalized_keys = [str(item).strip() for item in keys or [] if str(item).strip()]
    normalized_op = op.strip().lower().replace("-", "_")
    if not key.strip() and not normalized_keys and not owned and normalized_op not in {"list_owned", "release_owned"}:
        return LockResult(success=False, error="key_required")
    result: dict[str, Any] = await execute_lock_ops(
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
    return LockResult.model_validate(result)


def main() -> None:
    mcp.run("stdio")
