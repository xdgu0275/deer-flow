"""Bridge hooks for app-owned local Docker sandbox execution.

The harness package cannot import ``app.gateway`` directly. Gateway code
registers an implementation at startup/import time; sandbox tools call through
this module and receive a clear unavailable result when no app bridge exists.
"""

from __future__ import annotations

from typing import Any, Protocol


class LocalSandboxBridge(Protocol):
    def get_user_id(self) -> str | None: ...

    def has_local_sandbox(self, user_id: str) -> bool: ...

    def try_local_sandbox_sync(self, user_id: str, tool_name: str, params: dict, timeout: float = 30.0) -> tuple[bool, Any]: ...

    def has_any_connection(self) -> bool: ...


_bridge: LocalSandboxBridge | None = None


def register_local_sandbox_bridge(bridge: LocalSandboxBridge) -> None:
    global _bridge
    _bridge = bridge


def get_user_id() -> str | None:
    if _bridge is None:
        return None
    return _bridge.get_user_id()


def has_local_sandbox(user_id: str) -> bool:
    if _bridge is None:
        return False
    return _bridge.has_local_sandbox(user_id)


def try_local_sandbox_sync(user_id: str, tool_name: str, params: dict, timeout: float = 30.0) -> tuple[bool, Any]:
    if _bridge is None:
        return False, None
    return _bridge.try_local_sandbox_sync(user_id, tool_name, params, timeout)


def has_any_connection() -> bool:
    if _bridge is None:
        return False
    return _bridge.has_any_connection()
