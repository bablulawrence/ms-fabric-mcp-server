"""Deployment comparisons must be deterministic and never guess target identity."""

import base64
import json
from unittest.mock import Mock
from uuid import uuid4

import pytest

from ms_fabric_mcp_server.client.exceptions import FabricValidationError
from ms_fabric_mcp_server.services.deployment import (DeploymentService,
                                                      compare, inventory)

pytestmark = pytest.mark.unit


def bundle(kind="DataPipeline", content=None):
    path = f"/Folder/P.{kind}"
    key = str(uuid4())
    docs = {
        ".platform": {
            "metadata": {"type": kind, "displayName": "P"},
            "config": {"logicalId": key},
        },
        "pipeline-content.json": content or {"properties": {"activities": []}},
    }
    return {
        "itemDefinitionsIndex": [{"id": str(uuid4()), "rootPath": path}],
        "definitionParts": [
            {
                "path": path + "/" + name,
                "payload": base64.b64encode(json.dumps(doc).encode()).decode(),
                "payloadType": "InlineBase64",
            }
            for name, doc in docs.items()
        ],
    }


def test_preview_blocks_unsupported_and_missing_dependencies():
    source = bundle("Other", {"workspaceId": str(uuid4())})
    plan = compare(source, {"itemDefinitionsIndex": [], "definitionParts": []}, {})
    assert len(plan["blockers"]) == 2
    assert len(plan["changes"][0]["unresolved"]) == 1
    with pytest.raises(FabricValidationError):
        source["definitionParts"][0]["path"] = "/Folder/../Other/.platform"
        inventory(source)


def test_typed_references_and_empty_pipeline():
    workspace, artifact, notebook = [str(uuid4()) for _ in range(3)]
    source = bundle(
        content={
            "properties": {
                "notebookId": notebook,
                "uri": f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{artifact}/Tables/sales",
            }
        }
    )
    target = {"itemDefinitionsIndex": [], "definitionParts": []}
    plan = compare(source, target, {notebook: "Lakehouse"})
    assert set(plan["changes"][0]["unresolved"]) == {workspace, artifact, notebook}
    assert not compare(
        source,
        target,
        {notebook: "Notebook", workspace: "Workspace", artifact: "Lakehouse"},
    )["blockers"]
    source["definitionParts"][1]["payload"] = ""
    assert "malformed content" in compare(source, target, {})["blockers"][0]


def test_import_checks_target_identity_and_partial_results():
    items = Mock()
    items.list_items.return_value = []
    svc = DeploymentService(items)
    data = bundle()
    pre = svc.deploy("target", data, True, None)
    assert not pre["applied"] and not pre["blockers"]
    items.client.make_api_request.assert_not_called()
    with pytest.raises(FabricValidationError):
        svc.deploy("other", data, False, pre["version"])
    items.client.make_api_request.assert_not_called()
    items.client.make_api_request.return_value.json.return_value = {
        "importItemDefinitionsDetails": []
    }
    response = svc.deploy("target", data, False, pre["version"])
    assert response["status"] == "error" and response["applied"] is None
    assert items.client.make_api_request.call_args.kwargs["payload"]["options"] == {
        "allowPairingByName": False
    }


def test_identical_bundle_is_a_noop_and_name_collisions_block():
    data = bundle()
    items = Mock()
    items.list_items.return_value = [
        Mock(id=data["itemDefinitionsIndex"][0]["id"], type="DataPipeline")
    ]
    svc = DeploymentService(items)
    svc.export = Mock(return_value=data)
    result = svc.deploy("ws", data, False, "prior")
    assert result["changes"][0]["action"] == "unchanged"
    assert not result["applied"]
    assert svc.deploy("ws", bundle(), True, None)["blockers"] == ["Name collision: P"]
    items.client.make_api_request.assert_not_called()


def test_mixed_workspace_and_case_insensitive_receipts():
    notebook, workspace = str(uuid4()), str(uuid4())
    data = bundle(content={"properties": {"notebookId": notebook.upper()}})
    items = Mock()
    items.list_items.return_value = [
        Mock(id=notebook, type="Notebook"),
        Mock(id=str(uuid4()), type="SQLEndpoint"),
    ]
    svc = DeploymentService(items)
    preview = svc.deploy(workspace, data, True, None)
    assert not preview["blockers"]
    items.client.make_api_request.assert_not_called()
    logical = next(iter(inventory(data)))
    items.client.make_api_request.return_value.json.return_value = {
        "importItemDefinitionsDetails": [
            {"itemLogicalId": logical.upper(), "operationStatus": "Succeeded"}
        ]
    }
    assert svc.deploy(workspace.upper(), data, False, preview["version"])["applied"]
    target = data["itemDefinitionsIndex"][0]
    target["id"] = target["id"].upper()
    items.client.make_api_request.return_value.json.return_value = data
    assert svc.export(workspace, [target["id"].lower()]) == data
