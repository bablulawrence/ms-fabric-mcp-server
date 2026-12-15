"""Compare selected Fabric exports and prepare a reviewed bulk import."""

import base64
import hashlib
import json
import re
from dataclasses import dataclass
from uuid import UUID

from ..client.exceptions import FabricError, FabricValidationError
from .item import FabricItemService

_SUPPORTED = {"Notebook", "DataPipeline", "Report", "SemanticModel"}
_GUID = r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}"
_TYPES = {
    "workspaceid": "Workspace",
    "default_lakehouse_workspace_id": "Workspace",
    "notebookid": "Notebook",
    "referencename": "DataPipeline",
    "default_lakehouse": "Lakehouse",
    "lakehouseid": "Lakehouse",
    "artifactid": "Item",
    "connection": "Connection",
    "semanticmodelid": "SemanticModel",
}
_REFERENCE = re.compile(
    rf'"({"|".join(_TYPES)})"\s*:\s*"({_GUID})"|semanticmodelid=({_GUID})', re.I
)
_LAKE_PATHS = (
    re.compile(rf"onelake\.dfs\.fabric\.microsoft\.com/({_GUID})/({_GUID})", re.I),
    re.compile(
        rf"abfss?://({_GUID})@onelake\.dfs\.fabric\.microsoft\.com/({_GUID})", re.I
    ),
)


def _valid_content(kind: str, parts: dict[str, bytes]) -> bool:
    def obj(name: str) -> dict:
        doc = json.loads(parts.get(name, b"{}"))
        return doc if isinstance(doc, dict) else {}

    try:
        if kind == "DataPipeline":
            props = obj("pipeline-content.json").get("properties")
            return isinstance(props, dict) and isinstance(
                props.get("activities", []), list
            )
        if kind == "Notebook":
            return any(
                k
                in {
                    "notebook-content.py",
                    "notebook-content.scala",
                    "notebook-content.sql",
                    "notebook-content.r",
                }
                and data.strip()
                for k, data in parts.items()
            ) or isinstance(obj("notebook-content.ipynb").get("cells"), list)
        if kind == "Report":
            return bool(obj("definition.pbir").get("datasetReference")) and (
                isinstance(obj("report.json").get("sections"), list)
                or bool(obj("definition/report.json"))
            )
        if kind == "SemanticModel":
            return bool(obj("definition.pbism")) and (
                isinstance(obj("model.bim").get("model"), dict)
                or bool(parts.get("definition/model.tmdl", b"").strip())
            )
    except ValueError:
        return False
    return True


def _digest(data: dict) -> str:
    return hashlib.sha256(
        json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


@dataclass
class ExportItem:
    name: str
    kind: str
    root: str
    source_id: str
    parts: dict[str, str]
    references: set[tuple[str, str]]
    valid_content: bool


def inventory(bundle: dict) -> dict[str, ExportItem]:
    """Index by logical ID. Folder names alone are not a pairing key."""

    def invalid(detail: str) -> FabricValidationError:
        return FabricValidationError("bundle", "invalid", detail)

    index = bundle.get("itemDefinitionsIndex")
    parts = bundle.get("definitionParts")
    if not isinstance(index, list) or not isinstance(parts, list):
        raise invalid("Expected a Fabric bulk export with index and definition parts")
    groups = {}
    for entry in index:
        root = entry.get("rootPath") if isinstance(entry, dict) else None
        if (
            not isinstance(root, str)
            or not root.startswith("/")
            or root in groups
            or not re.fullmatch(_GUID, str(entry.get("id")))
        ):
            raise invalid("Missing or duplicate item root or invalid item ID")
        groups[root] = {}
    for part in parts:
        path = part.get("path") if isinstance(part, dict) else None
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or "\\" in path
            or any(piece in ("", ".", "..") for piece in path[1:].split("/"))
        ):
            raise invalid("Invalid part path")
        roots = [root for root in groups if path.startswith(root + "/")]
        if (
            len(roots) != 1
            or part.get("payloadType") != "InlineBase64"
            or not isinstance(part.get("payload"), str)
        ):
            raise invalid(f"Unowned or invalid part: {path}")
        group = groups[roots[0]]
        if path in group:
            raise invalid(f"Duplicate part: {path}")
        try:
            group[path] = base64.b64decode(part["payload"], validate=True)
        except ValueError as exc:
            raise invalid(f"Invalid Base64 in {path}") from exc
    items = {}
    for entry in index:
        root = entry["rootPath"]
        group = groups[root]
        try:
            platform = json.loads(group[root + "/.platform"])
            logical = str(UUID(platform["config"]["logicalId"]))
            name = platform["metadata"]["displayName"]
            kind = platform["metadata"]["type"]
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            raise invalid(f"Invalid or missing .platform identity at {root}") from exc
        if (
            logical in items
            or not isinstance(name, str)
            or not name.strip()
            or not isinstance(kind, str)
        ):
            raise invalid(f"Duplicate or invalid logical identity at {root}")
        refs = set()
        hashes = {}
        for path, raw in group.items():
            hashes[path[len(root) + 1 :]] = hashlib.sha256(raw).hexdigest()
            text = raw.decode("utf-8", errors="ignore")
            for field, ident, model in _REFERENCE.findall(text):
                refs.add(
                    (
                        _TYPES[field.lower()] if field else "SemanticModel",
                        (ident or model).lower(),
                    )
                )
            for pattern in _LAKE_PATHS:
                for workspace, artifact in pattern.findall(text):
                    refs.update(
                        [("Workspace", workspace.lower()), ("Item", artifact.lower())]
                    )
        valid = _valid_content(
            kind, {path[len(root) + 1 :]: v for path, v in group.items()}
        )
        items[logical] = ExportItem(
            name, kind, root, str(UUID(entry["id"])), hashes, refs, valid
        )
    return items


def compare(source: dict, target: dict, available: dict[str, str]) -> dict:
    current = inventory(target)
    incoming = inventory(source)
    if not incoming:
        raise FabricValidationError("bundle", "", "No items selected")
    changes = []
    issues = []
    names = set()
    for logical, item in incoming.items():
        prior = current.get(logical)
        key = (item.kind, item.name.casefold())
        if key in names or any(
            (other.kind, other.name.casefold()) == key and other_id != logical
            for other_id, other in current.items()
        ):
            issues.append(f"Name collision: {item.name}")
        names.add(key)
        if item.kind not in _SUPPORTED or (prior and prior.kind != item.kind):
            issues.append(f"Unsupported type or type change: {item.kind}")
        if len(item.parts) < 2 or not item.valid_content:
            issues.append(f"Missing or malformed content: {item.name}")
        old = prior.parts if prior else {}
        paths = sorted(
            p for p in old.keys() | item.parts.keys() if old.get(p) != item.parts.get(p)
        )
        action = (
            "create"
            if not prior
            else "update" if paths or item.root != prior.root else "unchanged"
        )
        missing = sorted(
            {
                ident
                for kind, ident in item.references
                if available.get(ident) != kind
                and not (
                    kind == "Item"
                    and ident in available
                    and available[ident] not in ("Workspace", "Connection")
                )
            }
        )
        if missing and action != "unchanged":
            issues.append(f"Unresolved references: {item.name}")
        changes.append(
            {
                "name": item.name,
                "type": item.kind,
                "logical_id": logical,
                "action": action,
                "changed_parts": paths,
                "unresolved": missing,
            }
        )
    return {"changes": changes, "blockers": issues}


class DeploymentService:
    def __init__(self, items: FabricItemService):
        self.items = items
        self.client = items.client

    def export(self, workspace: str, ids: list[str] | None = None) -> dict:
        if ids is not None:
            ids = [str(UUID(i)) for i in ids]
        if ids is not None and (not ids or len(set(ids)) != len(ids)):
            raise FabricValidationError("item_ids", "", "Select one or more unique IDs")
        payload = (
            {"mode": "All"}
            if ids is None
            else {"mode": "Selective", "items": [{"id": i} for i in ids]}
        )
        bundle = self.client.make_api_request(
            "POST",
            f"workspaces/{workspace}/items/bulkExportDefinitions",
            payload=payload,
            wait_for_lro=True,
        ).json()
        if ids and {
            str(UUID(row["id"])) for row in bundle["itemDefinitionsIndex"]
        } != set(ids):
            raise FabricError("Incomplete selective export")
        return bundle

    def deploy(
        self, workspace: str, bundle: dict, preview: bool, expected_version: str | None
    ) -> dict:
        incoming = inventory(bundle)
        kinds = {i.kind for i in incoming.values()} & _SUPPORTED
        available = {str(UUID(i.id)): i.type for i in self.items.list_items(workspace)}
        # SQL endpoints and unrelated item types cannot pair with the selected items.
        candidates = {key for key, kind in available.items() if kind in kinds}
        target = (
            self.export(workspace, sorted(candidates))
            if candidates
            else {"itemDefinitionsIndex": [], "definitionParts": []}
        )
        visible = {str(UUID(row["id"])) for row in target["itemDefinitionsIndex"]}
        resources = {**available, workspace.lower(): "Workspace"}
        if any(
            kind == "Connection" for i in incoming.values() for kind, _ in i.references
        ):
            resources.update(
                {
                    str(UUID(r["id"])): "Connection"
                    for page, _ in self.client.iter_pages("connections")
                    for r in page
                }
            )
        plan = compare(bundle, target, resources)
        if candidates - visible:
            plan["blockers"].append(
                "Target contains items not covered by the export. Cannot rule out pairing conflicts."
            )
        version = _digest(
            {
                "workspace": workspace.lower(),
                "bundle": bundle,
                "target": {
                    k: {"parts": v.parts, "root": v.root, "id": v.source_id}
                    for k, v in inventory(target).items()
                },
                "plan": plan,
            }
        )
        result = {"status": "success", "version": version, "applied": False, **plan}
        selected = {
            row["logical_id"] for row in plan["changes"] if row["action"] != "unchanged"
        }
        if preview or not selected:
            return result
        if expected_version != version or plan["blockers"]:
            raise FabricValidationError(
                "expected_version",
                "",
                "Preview is stale or blocked. Review the current plan.",
            )
        roots = tuple(incoming[i].root + "/" for i in selected)
        payload = {
            "definitionParts": [
                p for p in bundle["definitionParts"] if p["path"].startswith(roots)
            ],
            "options": {"allowPairingByName": False},
        }
        response = self.client.make_api_request(
            "POST",
            f"workspaces/{workspace}/items/bulkImportDefinitions",
            payload=payload,
            wait_for_lro=True,
        ).json()
        details = (
            response.get("importItemDefinitionsDetails")
            if isinstance(response, dict)
            else None
        )
        try:
            reported = {str(UUID(d["itemLogicalId"])) for d in details}
        except (ValueError, KeyError, TypeError, AttributeError):
            reported = set()
        if (
            not isinstance(details, list)
            or len(details) != len(selected)
            or reported != selected
            or any(d.get("operationStatus") != "Succeeded" for d in details)
        ):
            return {
                **result,
                "status": "error",
                "applied": None,
                "message": "Incomplete or partial import. Reconcile individual items before any retry.",
                "details": details,
            }
        return {**result, "applied": True, "details": details}
