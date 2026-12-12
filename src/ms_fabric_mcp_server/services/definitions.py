"""Optimistic edits to one JSON part of a Fabric definition."""

import base64
import hashlib
import json
from copy import deepcopy
from threading import RLock
from typing import Any, Callable

from ..client.exceptions import FabricError, FabricValidationError
from .item import FabricItemService


def _parts(envelope: dict) -> dict[str, dict]:
    parts = envelope["definition"]["parts"]
    indexed = {p["path"]: p for p in parts}
    if not parts or len(parts) != len(indexed):
        raise FabricError("Missing or duplicate definition parts")
    return indexed


def _json(part: dict) -> dict:
    value = json.loads(base64.b64decode(part["payload"], validate=True))
    if not isinstance(value, dict):
        raise FabricError(f"Expected a JSON object in {part['path']}")
    return value


def same_json(left: dict, right: dict) -> bool:
    """JSON booleans and numbers are distinct, unlike Python True and 1."""
    return json.dumps(left, sort_keys=True, allow_nan=False) == json.dumps(
        right, sort_keys=True, allow_nan=False
    )


def _version(envelope: dict) -> str:
    return hashlib.sha256(
        json.dumps(_parts(envelope), sort_keys=True).encode()
    ).hexdigest()


def _find(parts: dict[str, dict], path: str) -> str:
    if path == "*.ipynb":
        matches = [key for key in parts if key.endswith(".ipynb")]
        if len(matches) == 1:
            return matches[0]
    if path not in parts:
        raise FabricValidationError(
            "path", path, "Expected exactly one matching definition part"
        )
    return path


class DefinitionEditor:
    def __init__(self, items: FabricItemService):
        self.items = items
        self._locks = [RLock() for _ in range(64)]

    def inspect(
        self, workspace_id: str, item_id: str, path: str, format: str | None = None
    ) -> tuple[dict, str]:
        envelope = self.items.get_item_definition(workspace_id, item_id, format=format)
        parts = _parts(envelope)
        return _json(parts[_find(parts, path)]), _version(envelope)

    def edit(
        self,
        workspace_id: str,
        item_id: str,
        path: str,
        change: Callable[[dict], list[str]],
        preview: bool,
        expected_version: str | None = None,
        format: str | None = None,
        verify: Callable[[dict, dict], bool] = same_json,
    ) -> dict[str, Any]:
        if not preview and not expected_version:
            raise FabricValidationError(
                "expected_version", "", "Preview the change first and pass its version."
            )

        def read() -> dict:
            return self.items.get_item_definition(workspace_id, item_id, format=format)

        with self._locks[hash((workspace_id, item_id)) % len(self._locks)]:
            original = read()
            parts = _parts(original)
            path = _find(parts, path)
            version = _version(original)
            current = _json(parts[path])
            desired = deepcopy(current)
            changes = change(desired)
            result = {
                "status": "success",
                "workspace_id": workspace_id,
                "item_id": item_id,
                "version": version,
                "changes": changes,
                "applied": False,
            }
            if same_json(current, desired):
                return result
            if expected_version is not None and expected_version != version:
                raise FabricError(
                    "The definition changed since preview. Read it again before applying."
                )
            if preview:
                return result
            # Fabric does not provide an atomic compare-and-swap for updateDefinition.
            if _version(read()) != version:
                raise FabricError("Concurrent edit detected. Nothing was submitted.")
            payload = deepcopy(original["definition"])
            if format:
                payload["format"] = format
            payload["parts"] = [p for p in payload["parts"] if p["path"] != ".platform"]
            target = next(p for p in payload["parts"] if p["path"] == path)
            target["payload"] = base64.b64encode(
                json.dumps(desired, allow_nan=False).encode()
            ).decode()
            self.items.update_item_definition(
                workspace_id, item_id, {"definition": payload}
            )
            saved = read()
            actual = _parts(saved)
            if (
                path not in actual
                or not verify(_json(actual[path]), desired)
                or any(
                    actual.get(k) != part
                    for k, part in parts.items()
                    if k not in (path, ".platform")
                )
            ):
                raise FabricError(
                    "Write completed but the saved definition differs. Inspect it before retrying."
                )
            return {**result, "applied": True, "version": _version(saved)}
