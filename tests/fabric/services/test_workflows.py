"""Offline checks for incremental edits and stable references."""

import base64
import json
from copy import deepcopy
from unittest.mock import Mock

import pytest

from ms_fabric_mcp_server.client.exceptions import (FabricError,
                                                    FabricValidationError)
from ms_fabric_mcp_server.services.definitions import DefinitionEditor
from ms_fabric_mcp_server.services.engineering import (delta_metadata,
                                                       replace_sources)
from ms_fabric_mcp_server.services.pipeline_edit import extend_pipeline
from ms_fabric_mcp_server.services.reporting import (append_sections,
                                                     extend_model)
from ms_fabric_mcp_server.services.resolver import ResourceResolver

pytestmark = pytest.mark.unit


def test_model_extension_and_report_replay():
    dim = {"name": "Customer", "columns": [{"name": "Id"}]}
    fact = {"name": "Sale", "columns": [{"name": "CustomerId"}]}
    rel = {
        "name": "link",
        "fromTable": "Sale",
        "fromColumn": "CustomerId",
        "toTable": "Customer",
        "toColumn": "Id",
    }
    measure = {"name": "Count", "expression": "COUNTROWS(Sale)"}
    doc = {"model": {"tables": [dim]}}
    args = ([fact], [rel], {"Customer": [measure]}, [])
    assert len(extend_model(doc, *args)) == 3
    doc["model"]["tables"][1]["lineageTag"] = "generated"
    assert not extend_model(doc, *args)
    with pytest.raises(FabricValidationError):
        extend_model(doc, [], [dict(rel, toColumn="invalid")], {}, [])
    report = {"sections": [{"name": "old"}]}
    page = {"name": "new", "displayName": "New", "visualContainers": []}
    assert append_sections(report, [page])
    assert not append_sections(report, [page])
    assert report["sections"] == [{"name": "old"}, dict(page, ordinal=1)]


def test_combined_table_and_measure_replay_and_unrelated_changes():
    from ms_fabric_mcp_server.services.reporting import contains_fields

    table = {"name": "Orders", "measures": []}
    metrics = {"Orders": [{"name": "Total", "expression": "1"}]}
    doc = {"model": {}}
    assert len(extend_model(doc, [table], [], metrics, [])) == 2
    assert not extend_model(doc, [table], [], metrics, [])
    original = deepcopy(doc)
    doc["model"]["tables"][0]["isHidden"] = True
    assert not contains_fields(doc, original, strict=True)


@pytest.mark.asyncio
async def test_edit_semantic_model_measure_updates_preserves_identity_and_replays():
    from uuid import uuid4

    from fastmcp import Client, FastMCP

    from ms_fabric_mcp_server.tools.operations_tools import \
        register_operations_tools

    tag = "d77f34de-b574-4e2c-9c10-4839a9bbcabc"
    bim = {
        "compatibilityLevel": 1604,
        "model": {
            "tables": [
                {
                    "name": "Sales",
                    "columns": [{"name": "Amount", "dataType": "double"}],
                    "measures": [
                        {"name": "Gross Sales", "expression": "SUM(Sales[Amount])"},
                        {
                            "name": "Net Sales",
                            "expression": ["[Gross Sales]", "+ 0"],
                            "formatString": "#,0.00",
                            "displayFolder": "KPIs",
                            "description": "Primary KPI",
                            "lineageTag": tag,
                        },
                    ],
                }
            ]
        },
    }
    items = Mock()
    items.get_item_definition.return_value = definition(bim, "model.bim")

    def save(ws, item, body):
        items.get_item_definition.return_value = body

    items.update_item_definition.side_effect = save
    server = FastMCP("reporting")
    register_operations_tools(server, DefinitionEditor(items))
    ids = dict(workspace_id=str(uuid4()), semantic_model_id=str(uuid4()))

    async with Client(server) as client:
        for bad in (
            {"measure_updates": {"Missing": {"Net Sales": "1"}}},
            {"measure_updates": {"Sales": {}}},
            {"measure_updates": {"Sales": {"Unknown": "1"}}},
            {"measure_updates": {"Sales": {"Net Sales": "   "}}},
            {"measure_updates": {"Sales": {"Net Sales": "1", "net sales": "2"}}},
            {
                "measures": {
                    "Sales": [{"name": "Net Sales", "expression": "[Gross Sales]\n+ 0"}]
                },
                "measure_updates": {"Sales": {"Net Sales": "[Gross Sales] - 1"}},
            },
        ):
            err = await client.call_tool(
                "edit_semantic_model", {**ids, **bad}, raise_on_error=False
            )
            assert err.is_error
        items.update_item_definition.assert_not_called()

        conflict = await client.call_tool(
            "edit_semantic_model",
            {
                **ids,
                "measures": {
                    "Sales": [{"name": "Net Sales", "expression": "[Gross Sales] - 1"}]
                },
            },
            raise_on_error=False,
        )
        assert conflict.is_error and "measure_updates" in conflict.content[0].text

        same = await client.call_tool(
            "edit_semantic_model",
            {
                **ids,
                "measure_updates": {"Sales": {"net sales": "[Gross Sales]\r\n+ 0"}},
            },
        )
        assert same.structured_content["changes"] == []

        req = {
            **ids,
            "measure_updates": {"Sales": {"Net Sales": "[Gross Sales] - [Returns]"}},
        }
        preview = await client.call_tool("edit_semantic_model", req)
        assert preview.structured_content["changes"] == [
            "Update measure Sales.Net Sales"
        ]
        assert not preview.structured_content["applied"]
        applied = await client.call_tool(
            "edit_semantic_model",
            {
                **req,
                "preview": False,
                "expected_version": preview.structured_content["version"],
            },
        )
        assert applied.structured_content["applied"]
        replay = await client.call_tool("edit_semantic_model", req)
        assert replay.structured_content["changes"] == []

    items.update_item_definition.assert_called_once()
    saved_bim = json.loads(
        base64.b64decode(
            items.get_item_definition.return_value["definition"]["parts"][0]["payload"]
        )
    )
    updated = saved_bim["model"]["tables"][0]["measures"][1]
    assert updated == {
        "name": "Net Sales",
        "expression": "[Gross Sales] - [Returns]",
        "formatString": "#,0.00",
        "displayFolder": "KPIs",
        "description": "Primary KPI",
        "lineageTag": tag,
    }
    from ms_fabric_mcp_server.services.reporting import contains_fields

    mutated = deepcopy(saved_bim)
    mutated["model"]["tables"][0]["measures"][1]["lineageTag"] = "replaced-tag"
    assert not contains_fields(mutated, saved_bim, strict=True)


def test_model_expression_and_generated_annotation_normalization():
    from ms_fabric_mcp_server.services.reporting import contains_fields

    actual = {
        "expression": ["first", "second"],
        "annotations": [{"name": "PBI_Id", "value": "auto"}],
    }
    assert contains_fields(actual, {"expression": "first\r\nsecond"}, strict=True)
    assert not contains_fields(actual, {"expression": "first"}, strict=True)
    assert not contains_fields([{"name": None}, {"name": "x"}], [{"name": "x"}])


def test_report_readback_uses_names_and_ordinals_not_transport_order():
    from ms_fabric_mcp_server.services.reporting import contains_fields

    assert contains_fields({"height": 720.0}, {"height": 720}, strict=True)
    assert not contains_fields({"hidden": 1}, {"hidden": True}, strict=True)

    original = {"sections": [{"name": "First"}, {"name": "Second", "ordinal": 1}]}
    saved = deepcopy(original)
    saved["sections"].reverse()
    assert contains_fields(saved, original, strict=True)
    saved["sections"][0]["ordinal"] = 0
    assert not contains_fields(saved, original, strict=True)

    # Fabric fills default z=0.0 on new report.json visualContainers when omitted.
    requested_page = {
        "sections": [
            {
                "name": "Refunds",
                "visualContainers": [{"x": 10, "y": 10, "height": 120, "width": 250}],
            }
        ]
    }
    fabric_saved = {
        "sections": [
            {
                "name": "Refunds",
                "visualContainers": [
                    {"x": 10.0, "y": 10.0, "z": 0.0, "height": 120.0, "width": 250.0}
                ],
            }
        ]
    }
    assert contains_fields(fabric_saved, requested_page, strict=True)
    fabric_saved["sections"][0]["visualContainers"][0]["z"] = 5.0
    assert not contains_fields(fabric_saved, requested_page, strict=True)
    assert not contains_fields(
        {"metadata": {"visualContainer": {"x": 1, "z": 0.0}}},
        {"metadata": {"visualContainer": {"x": 1}}},
        strict=True,
    )
    assert not contains_fields(
        {"metadata": {"visualContainers": [{"x": 1, "z": 0.0}]}},
        {"metadata": {"visualContainers": [{"x": 1}]}},
        strict=True,
    )


def test_job_controls_and_connection_projection():
    from ms_fabric_mcp_server.tools.operations_tools import \
        register_operations_tools
    from tests.fabric.tools.utils import capture_tools

    tools, mcp = capture_tools()
    editor = Mock()
    api = editor.items.client
    register_operations_tools(mcp, editor)
    malformed = tools["create_report"]("w", "Report", {"parts": [None]})
    assert malformed["error_code"] == "VALIDATION_ERROR"
    envelope = definition({}, "definition.pbir")["definition"]
    envelope["parts"][1]["path"] = ".platform"
    editor.items.create_item.return_value.id = "r"
    tools["create_report"]("w", "Report", envelope)
    assert [
        p["path"]
        for p in editor.items.create_item.call_args.args[1]["definition"]["parts"]
    ] == ["definition.pbir"]
    api.iter_pages.return_value = iter(
        [([{"id": "con", "credentialDetails": {}, "displayName": "Source"}], "next")]
    )
    result = tools["list_connections"]()
    assert result["entries"] == [{"id": "con", "displayName": "Source"}]


def test_manage_connection_workflows_and_secret_safety(monkeypatch):
    from uuid import uuid4

    from ms_fabric_mcp_server.tools.operations_tools import \
        register_operations_tools
    from tests.fabric.tools.utils import capture_tools

    tools, mcp = capture_tools()
    editor = Mock()
    api = editor.items.client
    register_operations_tools(mcp, editor)

    cid = uuid4()
    api.iter_pages.return_value = iter(
        [
            (
                [
                    {
                        "id": str(cid),
                        "displayName": "SourceB",
                        "connectivityType": "OnPremisesGateway",
                        "connectionDetails": {
                            "type": "PostgreSQL",
                            "path": "ds1;olist",
                        },
                        "credentialDetails": {
                            "credentialType": "Basic",
                            "password": "should-never-appear",
                        },
                    }
                ],
                None,
            )
        ]
    )
    listed = tools["list_connections"]()
    assert listed["entries"] == [
        {
            "id": str(cid),
            "displayName": "SourceB",
            "connectivityType": "OnPremisesGateway",
            "connection_type": "PostgreSQL",
            "connection_path": "ds1;olist",
            "credential_type": "Basic",
        }
    ]
    assert "should-never-appear" not in json.dumps(listed)

    api.make_api_request.return_value.json.return_value = {
        "status": "Offline",
        "errors": [
            {
                "errorCode": "DMTS_OAuthTokenRefreshFailedError",
                "message": "expired",
                "isRetriable": False,
            }
        ],
    }
    tested = tools["manage_connection"](action="test", connection_id=cid)
    assert tested["connection_status"] == "Offline"
    assert tested["errors"][0]["error_code"] == "DMTS_OAuthTokenRefreshFailedError"
    api.make_api_request.assert_called_with(
        "POST", f"connections/{cid}/testConnection", payload={}, wait_for_lro=True
    )

    api.iter_pages.return_value = iter(
        [
            ([{"type": "SQL", "creationMethods": [{"name": "Sql"}]}], "p2"),
            (
                [
                    {
                        "type": "Web",
                        "creationMethods": [
                            {
                                "name": "Web",
                                "parameters": [
                                    {
                                        "name": "url",
                                        "dataType": "Text",
                                        "required": True,
                                    }
                                ],
                            }
                        ],
                        "supportedCredentialTypes": ["Anonymous", "Basic"],
                    }
                ],
                None,
            ),
        ]
    )
    found = tools["manage_connection"](action="types", connection_type="web")
    assert len(found["entries"]) == 1 and found["entries"][0]["type"] == "Web"

    api.iter_pages.return_value = iter(
        [
            (
                [
                    {
                        "id": "gw-1",
                        "displayName": "lab-gw",
                        "type": "OnPremises",
                        "version": "1.0",
                        "numberOfMemberGateways": 1,
                        "publicKey": {"modulus": "private-rsa"},
                    }
                ],
                None,
            )
        ]
    )
    gws = tools["manage_connection"](action="gateways")
    assert gws["entries"][0]["id"] == "gw-1"
    assert "publicKey" not in json.dumps(gws)

    assert (
        tools["manage_connection"](
            action="create",
            gateway_id=uuid4(),
            display_name="GwConn",
            connection_type="SQL",
            creation_method="Sql",
            parameters=[],
            credential_type="Anonymous",
        )["error_code"]
        == "VALIDATION_ERROR"
    )
    assert (
        tools["manage_connection"](
            action="create",
            display_name="BadEnv",
            connection_type="Web",
            creation_method="Web",
            parameters=[
                {"name": "url", "dataType": "Text", "value": "https://example.test"}
            ],
            credential_type="Basic",
            credential_env_vars={
                "username": "FABRIC_CONN_MISSING_U",
                "password": "FABRIC_CONN_MISSING_P",
            },
        )["error_code"]
        == "VALIDATION_ERROR"
    )
    raw_secret_err = tools["manage_connection"](
        action="create",
        display_name="RawSecret",
        connection_type="Web",
        creation_method="Web",
        parameters=[
            {"name": "url", "dataType": "Text", "value": "https://example.test"}
        ],
        credential_type="Key",
        credential_env_vars={"key": "RAW-SUPER-SECRET-TOKEN-999"},
    )
    assert raw_secret_err["error_code"] == "VALIDATION_ERROR"
    assert "RAW-SUPER-SECRET-TOKEN-999" not in json.dumps(raw_secret_err)

    arbitrary_env_err = tools["manage_connection"](
        action="create",
        display_name="HostToken",
        connection_type="Web",
        creation_method="Web",
        parameters=[
            {"name": "url", "dataType": "Text", "value": "https://example.test"}
        ],
        credential_type="Key",
        credential_env_vars={"key": "GITHUB_TOKEN"},
    )
    assert arbitrary_env_err["error_code"] == "VALIDATION_ERROR"
    assert "GITHUB_TOKEN" not in json.dumps(arbitrary_env_err)

    monkeypatch.setenv("FABRIC_CONN_TEST_USER", "svc_user")
    monkeypatch.setenv("FABRIC_CONN_TEST_PASS", "super-secret-value")
    api.make_api_request.return_value.json.return_value = {
        "id": str(cid),
        "displayName": "Rates",
        "connectivityType": "ShareableCloud",
        "privacyLevel": "Public",
        "connectionDetails": {
            "type": "Web",
            "path": "https://user:pass@example.test/rates?sig=token#frag",
        },
        "credentialDetails": {"credentialType": "Basic"},
    }
    created = tools["manage_connection"](
        action="create",
        display_name="Rates",
        connection_type="Web",
        creation_method="Web",
        parameters=[
            {"name": "url", "dataType": "Text", "value": "https://example.test"}
        ],
        credential_type="Basic",
        privacy_level="Public",
        credential_env_vars={
            "username": "FABRIC_CONN_TEST_USER",
            "password": "FABRIC_CONN_TEST_PASS",
        },
    )
    assert created["status"] == "success"
    assert created["connection"]["connection_path"] == "https://example.test/rates"
    assert "super-secret-value" not in json.dumps(created)
    assert "sig=token" not in json.dumps(created)
    assert "user:pass" not in json.dumps(created)
    sent = api.make_api_request.call_args.kwargs["payload"]
    assert sent["credentialDetails"]["credentials"] == {
        "credentialType": "Basic",
        "username": "svc_user",
        "password": "super-secret-value",
    }

    api.make_api_request.return_value.json.return_value = {"status": "Succeeded"}
    assert (
        tools["manage_connection"](action="test", connection_id=cid)["status"]
        == "error"
    )
    assert (
        tools["manage_connection"](
            action="create",
            display_name="NoId",
            connection_type="Web",
            creation_method="Web",
            parameters=[
                {"name": "url", "dataType": "Text", "value": "https://example.test"}
            ],
            credential_type="Anonymous",
        )["status"]
        == "error"
    )

    deleted = tools["manage_connection"](action="delete", connection_id=cid)
    assert deleted == {"status": "success", "deleted_connection_id": str(cid)}
    api.make_api_request.assert_called_with(
        "DELETE", f"connections/{cid}", wait_for_lro=True
    )


def test_item_schedule_controls():
    from ms_fabric_mcp_server.tools.operations_tools import \
        register_operations_tools
    from tests.fabric.tools.utils import capture_tools

    tools, mcp = capture_tools()
    editor = Mock()
    api = editor.items.client
    register_operations_tools(mcp, editor)
    invalid = tools["item_schedules"]("w", "i", "Pipeline", action="delete")
    assert invalid["status"] == "error"
    api.make_api_request.assert_not_called()
    api.make_api_request.return_value.json.return_value = {"id": "s", "enabled": False}
    tools["item_schedules"](
        "w",
        "i",
        "Pipeline",
        action="create",
        configuration={"type": "Daily"},
        enabled=False,
    )
    api.make_api_request.assert_called_once_with(
        "POST",
        "workspaces/w/items/i/jobs/Pipeline/schedules",
        payload={"enabled": False, "configuration": {"type": "Daily"}},
    )
    assert tools["cancel_item_job"]("w", "i", "j")["status"] == "accepted"
    api.make_api_request.assert_called_with(
        "POST", "workspaces/w/items/i/jobs/instances/j/cancel"
    )


def test_delta_schema_and_table_requests_do_not_need_spark():
    files = Mock()
    files._request.return_value.json.return_value = {
        "tables": [{"name": "Order Lines"}],
        "next_page_token": "a+b",
    }
    page = delta_metadata(files, "ws", "lake", "e u", None, "a+b")
    assert page["tables"] == ["Order Lines"]
    assert "schema_name=e+u&page_token=a%2Bb" in files._request.call_args.args[1]
    files._request.return_value.json.return_value = {
        "name": "Order Lines",
        "columns": [{"name": "ID"}],
    }
    assert delta_metadata(files, "ws", "lake", "e u", "Order Lines", None)[
        "columns"
    ] == [{"name": "ID"}]
    assert files._request.call_args.args[1].endswith("/tables/lake.e%20u.Order%20Lines")


@pytest.mark.parametrize("payload", [{}, {"tables": None}])
def test_empty_delta_schema(payload):
    files = Mock()
    files._request.return_value.json.return_value = payload
    assert delta_metadata(files, "ws", "lake", "dbo", None, None)["tables"] == []


def test_diagnostics_before_session_creation():
    from ms_fabric_mcp_server.tools.engineering_tools import \
        register_engineering_tools
    from tests.fabric.tools.utils import capture_tools

    tools, mcp = capture_tools()
    files, notebooks = Mock(), Mock()
    notebooks.get_notebook_run_details.return_value = {
        "error_code": "SESSION_NOT_FOUND",
        "workspace_id": "ws",
        "notebook_id": "nb",
        "message": "missing",
    }
    files.client.make_api_request.return_value.json.return_value = {
        "status": "Failed",
        "failureReason": {"message": "Missing language"},
    }
    register_engineering_tools(mcp, Mock(), files, notebooks)
    summary = tools["diagnose_notebook_run"]("Lab", "Test", "job", True)["summary"]
    assert summary["failure_reason"]["message"] == "Missing language"
    notebooks.driver_logs_for_run.assert_not_called()


def test_diagnosis_reads_logs_for_the_same_resolved_run():
    from ms_fabric_mcp_server.tools.engineering_tools import \
        register_engineering_tools
    from tests.fabric.tools.utils import capture_tools

    tools, mcp = capture_tools()
    notebooks = Mock()
    details = {
        "status": "success",
        "execution_summary": {"spark_application_id": "app"},
    }
    notebooks.get_notebook_run_details.return_value = details
    notebooks.driver_logs_for_run.return_value = {
        "status": "success",
        "log_content": (
            "Spark session available\n"
            "---------------------------------------------------------------------------\n"
            "AnalysisException Traceback (most recent call last)\n"
            "Cell In[12], line 12\n"
            "AnalysisException: UNRESOLVED_COLUMN CategoryName\n"
            "Calling LA appender v2 Stop...\n"
            + "\n".join(f"shutdown-hook-0 noise line {i}" for i in range(90))
            + "\nEnd of LogType:stdout\n"
        ),
    }
    register_engineering_tools(mcp, Mock(), Mock(), notebooks)
    result = tools["diagnose_notebook_run"]("Lab", "Test", "job", True)
    assert "UNRESOLVED_COLUMN CategoryName" in result["error_excerpt"]
    assert "Cell In[12], line 12" in result["error_excerpt"]
    assert "shutdown-hook-0" not in result["error_excerpt"]
    assert "End of LogType:stdout" in result["log_tail"]
    notebooks.get_notebook_run_details.assert_called_once_with("Lab", "Test", "job")
    notebooks.driver_logs_for_run.assert_called_once_with(
        details, log_type="stdout", max_lines=None
    )


def test_extract_error_excerpt_edge_cases():
    from ms_fabric_mcp_server.services.engineering import extract_error_excerpt

    # 1. Pre-shutdown notebook error must not be shadowed by shutdown-hook/atexit errors or NEE lines.
    shadowed = "\n".join(
        [
            "Traceback (most recent call last):",
            "  File 'cell1.py', line 2",
            "ValueError: bad schema",
            "Calling LA appender v2 Stop...",
            "shutdown-hook-0 ERROR cleanup failed",
            "Traceback (most recent call last):",
            "  File 'atexit.py', line 9",
            "RuntimeError: teardown error",
            "2026-12-14 INFO NEE.TextReaderFactory.Register -> Registering",
            "End of LogType:stdout",
        ]
    )
    ex1 = extract_error_excerpt(shadowed)
    assert ex1 is not None
    assert "ValueError: bad schema" in ex1
    assert "teardown error" not in ex1
    assert "NEE.TextReaderFactory" not in ex1

    # 2. Fallback marker scan must keep the exception line even when AsyncAppender noise precedes it.
    preceded = "\n".join(
        [
            "Spark session available",
            "AsyncAppender-Dispatcher-Thread-0 WARN noise",
            "AnalysisException: UNRESOLVED_COLUMN CategoryName",
            "Calling LA appender v2 Stop...",
            "shutdown-hook-0 noise",
            "org.apache.spark.SparkException: listener failed during shutdown",
        ]
    )
    ex2 = extract_error_excerpt(preceded)
    assert ex2 is not None
    assert "AnalysisException: UNRESOLVED_COLUMN CategoryName" in ex2
    assert "AsyncAppender-Dispatcher-Thread" not in ex2
    assert "shutdown-hook-0" not in ex2

    # 3. Long Py4J traceback stays strictly <= max_chars and retains the Py4JJavaError line.
    long_log = "\n".join(
        ["Traceback (most recent call last):", "Cell In[1], line 4"]
        + [f"  File 'frame_{i}.py', line {i}, in fn_{i}: {'x' * 70}" for i in range(40)]
        + ["Py4JJavaError: An error occurred while calling o99.saveAsTable: AnalysisException: bad col"]
        + [f"    at org.apache.spark.sql.Exec.run(Exec.scala:{i}) {'y' * 70}" for i in range(40)]
    )
    ex3 = extract_error_excerpt(long_log, max_chars=4096)
    assert ex3 is not None
    assert len(ex3) <= 4096
    assert "Py4JJavaError:" in ex3

    # 4. Small max_chars never produces negative-slice overflow.
    ex4 = extract_error_excerpt(long_log, max_chars=30)
    assert ex4 is not None
    assert len(ex4) <= 30


def test_cell_reads_expose_counts_without_output_bodies():
    from ms_fabric_mcp_server.tools.engineering_tools import \
        register_engineering_tools
    from tests.fabric.tools.utils import capture_tools

    tools, mcp = capture_tools()
    editor = Mock()
    editor.inspect.return_value = (
        {
            "cells": [
                {"cell_type": "markdown", "source": "Keep"},
                {
                    "cell_type": "code",
                    "source": "x",
                    "outputs": [{"text": "private"}],
                    "execution_count": 4,
                },
                {
                    "cell_type": "code",
                    "source": "y",
                    "outputs": [],
                    "execution_count": None,
                },
                {"cell_type": "code", "source": "z", "outputs": None},
                {"cell_type": "code", "source": "a"},
                {"cell_type": "code", "source": "b", "outputs": "malformed"},
            ]
        },
        "version",
    )
    register_engineering_tools(mcp, editor, Mock(), Mock())
    cells = tools["get_notebook_cells"]("ws", "nb")["cells"]
    assert "output_count" not in cells[0]
    assert [(c["output_count"], c["execution_count"]) for c in cells[1:]] == [
        (1, 4),
        (0, None),
        (0, None),
        (0, None),
        (None, None),
    ]
    assert "private" not in json.dumps(cells)


def test_notebook_edit_preserves_other_cells_and_metadata():
    notebook = {
        "cells": [
            {"cell_type": "markdown", "source": ["Keep"]},
            {
                "cell_type": "code",
                "metadata": {"tag": "keep"},
                "outputs": [1],
                "source": ["old"],
            },
        ]
    }
    items = Mock()
    items.get_item_definition.return_value = definition(notebook, "nb.ipynb")

    def save(ws, item, body):
        assert body["definition"]["format"] == "ipynb"
        items.get_item_definition.return_value = body

    items.update_item_definition.side_effect = save
    editor = DefinitionEditor(items)

    def edit(doc):
        return replace_sources(doc, {"1": "new"})

    args = ("ws", "item", "*.ipynb", edit)
    pre = editor.edit(*args, True, format="ipynb")
    editor.edit(*args, False, pre["version"], "ipynb")
    doc, _ = editor.inspect("ws", "item", "*.ipynb", "ipynb")
    assert doc["cells"][0] == notebook["cells"][0]
    assert doc["cells"][1] == {
        "metadata": {"tag": "keep"},
        "cell_type": "code",
        "source": ["new"],
        "outputs": [],
        "execution_count": None,
    }
    with pytest.raises(FabricValidationError):
        replace_sources(doc, {"2": "oops"})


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


@pytest.mark.asyncio
async def test_typed_copies_and_raw_activities_share_one_verified_edit():
    from uuid import uuid4

    from fastmcp import Client, FastMCP

    from ms_fabric_mcp_server.tools.workflow_tools import \
        register_workflow_tools

    server = FastMCP("pipeline")
    items = Mock()
    items.get_item_definition.return_value = definition(
        {"properties": {"activities": [{"name": "Publish", "type": "Wait"}]}}
    )

    def save(ws, item, body):
        items.get_item_definition.return_value = body

    items.update_item_definition.side_effect = save
    register_workflow_tools(server, Mock(), DefinitionEditor(items))
    copy = dict(
        name="Load",
        source_type="PostgreSqlSource",
        source_connection_id=str(uuid4()),
        source_schema="public",
        source_table="orders",
        destination_schema="bronze",
        destination_table="orders",
        destination_connection_id=str(uuid4()),
        destination_lakehouse_id=str(uuid4()),
        mode="Overwrite",
    )
    args = dict(
        workspace_id=str(uuid4()),
        pipeline_id=str(uuid4()),
        activities=[{"name": "Ready", "type": "Wait"}],
        copies=[
            copy,
            dict(
                copy,
                name="Load2",
                source_table="sales",
                destination_table="sales",
                mode="Append",
            ),
        ],
        dependencies={"Publish": ["Load", "Load2", "Ready"]},
    )
    async with Client(server) as client:
        for bad in (
            {"dependencies": {"Publish": []}},
            {"copies": [dict(copy, source_type="PostgreSql")]},
            {"copies": [dict(copy, source_type="LakehouseTableSource")]},
            {"copies": [dict(copy, destination_table=" ")]},
            {"copies": [dict(copy, source_sql_query="SELECT 1")]},
        ):
            error = await client.call_tool(
                "edit_pipeline", {**args, **bad}, raise_on_error=False
            )
            assert error.is_error
        items.get_item_definition.assert_not_called()
        preview = await client.call_tool("edit_pipeline", args)
        items.update_item_definition.assert_not_called()
        args.update(
            preview=False, expected_version=preview.structured_content["version"]
        )
        applied = await client.call_tool("edit_pipeline", args)
        assert applied.structured_content["applied"]
        replay = await client.call_tool("edit_pipeline", args)
        assert not replay.structured_content["changes"]
    items.update_item_definition.assert_called_once()
    saved = items.get_item_definition.return_value["definition"]["parts"][0]
    publish, ready, first, second = json.loads(base64.b64decode(saved["payload"]))[
        "properties"
    ]["activities"]
    assert [e["activity"] for e in publish["dependsOn"]] == ["Load", "Load2", "Ready"]
    assert ready["type"] == "Wait"
    source = first["typeProperties"]["source"]["datasetSettings"]
    assert source["type"] == "PostgreSqlTable"
    assert source["externalReferences"]["connection"] == copy["source_connection_id"]
    sink = first["typeProperties"]["sink"]
    assert sink["tableActionOption"] == "Overwrite"
    assert second["typeProperties"]["sink"]["tableActionOption"] == "Append"
    settings = sink["datasetSettings"]
    assert settings["typeProperties"] == {"schema": "bronze", "table": "orders"}
    connection = settings["connectionSettings"]["properties"]
    assert (
        connection["typeProperties"]["artifactId"] == copy["destination_lakehouse_id"]
    )
    assert connection["typeProperties"]["workspaceId"] == args["workspace_id"]
    assert (
        connection["externalReferences"]["connection"]
        == copy["destination_connection_id"]
    )


def test_typed_copy_preserves_unrelated_prerequisites_on_extension_and_replay():
    copy = {"name": "Load", "type": "Copy", "dependsOn": []}
    doc = {
        "properties": {
            "activities": [{"name": name, "type": "Wait"} for name in ("A", "B")]
        }
    }
    extend_pipeline(doc, [], {"Load": ["A"]}, copies=[copy])
    assert extend_pipeline(doc, [], {"Load": ["B"]}, copies=[copy]) == [
        "Require B before Load"
    ]
    assert not extend_pipeline(doc, [], {"Load": ["A"]}, copies=[copy])
    edges = doc["properties"]["activities"][-1]["dependsOn"]
    assert [edge["activity"] for edge in edges] == ["A", "B"]
    with pytest.raises(FabricValidationError, match="Conflicting activity"):
        extend_pipeline(doc, [copy], {"Load": ["A"]})
    edges[0]["dependencyConditions"] = ["Failed"]
    with pytest.raises(FabricValidationError, match="Conflicting condition"):
        extend_pipeline(doc, [], {"Load": ["A"]}, copies=[copy])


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
