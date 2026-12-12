"""Short lived name resolution for reads. Writes use stable IDs."""

import time
from concurrent.futures import Future
from threading import RLock
from typing import Callable

from mcp.server.lowlevel.server import request_ctx

from ..client.exceptions import (FabricItemNotFoundError,
                                 FabricValidationError,
                                 FabricWorkspaceNotFoundError)
from .item import FabricItemService
from .workspace import FabricWorkspaceService


class ResourceResolver:
    def __init__(self, workspaces: FabricWorkspaceService, items: FabricItemService):
        self.workspaces = workspaces
        self.items = items
        self._cache: dict[tuple, tuple[float, str]] = {}
        self._loads: dict[tuple, Future[str | None]] = {}
        self._lock = RLock()

    def clear(self) -> None:
        with self._lock:
            self._cache.clear()
            self._loads.clear()

    def _lookup(
        self, key: tuple, name: str, load: Callable, refresh: bool
    ) -> str | None:
        session = getattr(request_ctx.get(None), "session", None)
        key = (session, *key, name)
        with self._lock:
            cached = self._cache.get(key)
            if not refresh and cached and cached[0] > time.monotonic():
                return cached[1]
            self._cache.pop(key, None)
            pending = self._loads.get(key)
            if pending is None:
                flight: Future[str | None] = Future()
                self._loads[key] = flight
        if pending is not None:
            return pending.result()
        try:
            matches = [r.id for r in load() if r.display_name == name]
            if len(matches) > 1:
                raise FabricValidationError(
                    "display_name", name, "Ambiguous name. Use explicit IDs."
                )
            value = matches[0] if matches else None
            with self._lock:
                if value and self._loads.get(key) is flight:
                    if len(self._cache) >= 256:
                        self._cache.pop(next(iter(self._cache)))
                    self._cache[key] = (time.monotonic() + 30, value)
            flight.set_result(value)
            return value
        except Exception as exc:
            flight.set_exception(exc)
            raise
        finally:
            with self._lock:
                if self._loads.get(key) is flight:
                    del self._loads[key]

    def resolve(
        self, workspace_name: str, item_name: str, item_type: str, refresh: bool = False
    ) -> tuple[str, str]:
        workspace = self._lookup(
            (), workspace_name, self.workspaces.list_workspaces, refresh
        )
        if not workspace:
            raise FabricWorkspaceNotFoundError(workspace_name)
        item = self._lookup(
            (workspace, item_type),
            item_name,
            lambda: self.items.list_items(workspace, item_type),
            refresh,
        )
        if not item:
            raise FabricItemNotFoundError(item_type, item_name, workspace)
        return workspace, item
