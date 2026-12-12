"""Offline checks for incremental edits and stable references."""

import base64
import json
from copy import deepcopy
from unittest.mock import Mock

import pytest

from ms_fabric_mcp_server.client.exceptions import (FabricError,
                                                    FabricValidationError)
from ms_fabric_mcp_server.services.definitions import DefinitionEditor
from ms_fabric_mcp_server.services.pipeline_edit import extend_pipeline
from ms_fabric_mcp_server.services.resolver import ResourceResolver

pytestmark = pytest.mark.unit


def definition(content, path="pipeline-content.json"):
    return {
        "definition": {
            "parts": [
                {
                    "path": path,
                    "payloadType": "InlineBase64",
                    "payload": base64.b64encode(json.dumps(content).encode()).decode(),
                },
                {"path": "other", "payloadType": "InlineBase64", "payload": "e30="},
            ]
        }
    }


def test_batch_preview_commit_and_resume():
    items = Mock()
    editor = DefinitionEditor(items)
    initial = definition(
        {
            "properties": {
                "activities": [{"type": "TridentNotebook", "name": "Transform"}],
                "description": "Keep",
            }
        }
    )
    items.get_item_definition.return_value = initial

    def write(ws, item, body):
        items.get_item_definition.return_value = body

    items.update_item_definition.side_effect = write
    additions = [{"name": str(i), "type": "Copy"} for i in range(3)]

    def change(content):
        return extend_pipeline(content, additions, {"Transform": ["0", "1", "2"]})

    args = ("ws", "pipe", "pipeline-content.json", change)
    preview = editor.edit(*args, preview=True)
    assert len(preview["changes"]) == 6 and not items.update_item_definition.called
    items.reset_mock()
    applied = editor.edit(*args, preview=False, expected_version=preview["version"])
    assert applied["applied"] and items.get_item_definition.call_count == 3
    saved = items.get_item_definition.return_value["definition"]["parts"]
    assert saved[1] == initial["definition"]["parts"][1]
    properties = json.loads(base64.b64decode(saved[0]["payload"]))["properties"]
    assert properties["description"] == "Keep" and len(properties["activities"]) == 4
    assert len(properties["activities"][0]["dependsOn"]) == 3
    assert (
        editor.edit(*args, preview=False, expected_version=preview["version"])[
            "changes"
        ]
        == []
    )
    items.update_item_definition.assert_called_once()


@pytest.mark.parametrize(
    "deps", [{"A": ["B"], "B": ["A"]}, {"A": ["missing"]}, {"A": ["A"]}]
)
def test_invalid_graph_is_rejected(deps):
    with pytest.raises(FabricValidationError):
        extend_pipeline(
            {"properties": {}}, [{"name": n, "type": "Wait"} for n in ("A", "B")], deps
        )


def test_concurrent_change_aborts_before_write():
    items = Mock()
    original = definition({"properties": {"activities": []}})
    other = deepcopy(original)
    other["definition"]["parts"][1]["payload"] = "YQ=="
    editor = DefinitionEditor(items)

    def change(content):
        return extend_pipeline(content, [{"type": "Wait", "name": "A"}], {})

    args = ("ws", "pipe", "pipeline-content.json", change)
    with pytest.raises(FabricValidationError, match="expected_version"):
        editor.edit(*args, False)
    items.get_item_definition.side_effect = [original, original, other]
    version = editor.edit(*args, True)["version"]
    with pytest.raises(FabricError, match="Concurrent"):
        editor.edit(*args, False, version)
    items.update_item_definition.assert_not_called()


def test_replay_rejects_ambiguous_conditions_and_types():
    target = {"name": "B", "type": "Wait", "value": True}
    content = {"properties": {"activities": [{"name": "A", "type": "Wait"}, target]}}
    with pytest.raises(FabricValidationError, match="Conflicting condition"):
        extend_pipeline(
            content,
            [
                dict(
                    target,
                    dependsOn=[{"activity": "A", "dependencyConditions": ["Failed"]}],
                )
            ],
            {"B": ["A"]},
        )
    with pytest.raises(FabricValidationError, match="Conflicting activity"):
        extend_pipeline(content, [dict(target, value=1)], {})


def test_lookup_invalidation_during_read():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    resolver = ResourceResolver(Mock(), Mock())
    started, release = Event(), Event()

    def load():
        started.set()
        assert release.wait(5)
        return [Mock(id="old", display_name="W")]

    with ThreadPoolExecutor(max_workers=2) as pool:
        work = pool.submit(resolver._lookup, (), "W", load, False)
        assert started.wait(2)
        try:
            pool.submit(resolver.clear).result(2)
        finally:
            release.set()
        assert work.result() == "old"
    assert (
        resolver._lookup((), "W", lambda: [Mock(id="new", display_name="W")], False)
        == "new"
    )


def test_name_lookup_reuse_reset_and_ambiguity():
    ws, items = Mock(), Mock()
    ws.list_workspaces.return_value = [Mock(id="ws", display_name="Lab")]
    items.list_items.return_value = [Mock(id="p", display_name="P")]
    resolver = ResourceResolver(ws, items)
    key = ("Lab", "P", "DataPipeline")
    assert resolver.resolve(*key) == resolver.resolve(*key) == ("ws", "p")
    ws.list_workspaces.assert_called_once()
    items.list_items.assert_called_once()
    resolver.clear()
    items.list_items.return_value.append(Mock(id="other", display_name="P"))
    with pytest.raises(FabricValidationError, match="Ambiguous"):
        resolver.resolve(*key)
