"""Unit tests for server factory."""

from unittest.mock import Mock, patch

import pytest


@pytest.mark.unit
class TestServerFactory:
    """Test suite for create_fabric_server."""

    @pytest.mark.asyncio
    async def test_compact_items_across_page_boundaries(self, mock_requests_response):
        import json

        from fastmcp import Client

        from ms_fabric_mcp_server import create_fabric_server
        from ms_fabric_mcp_server.client import FabricClient

        def respond(method, endpoint):
            if endpoint == "workspaces":
                return mock_requests_response(
                    200, {"value": [{"id": "ws", "displayName": "Lab"}]}
                )
            second = "continuationToken=more" in endpoint
            rows = [
                {
                    "id": str(i).zfill(36),
                    "displayName": f"Notebook_{i:04d}",
                    "type": "Notebook",
                }
                for i in (range(517, 1000) if second else range(517))
            ]
            return mock_requests_response(
                200, {"value": rows, "continuationToken": None if second else "more"}
            )

        with patch.object(FabricClient, "make_api_request", side_effect=respond):
            async with Client(create_fabric_server()) as client:
                token = None
                ids = []
                for _ in range(12):
                    page = (
                        await client.call_tool(
                            "list_items",
                            {
                                "workspace_name": "Lab",
                                "compact": True,
                                "continuation_token": token,
                            },
                        )
                    ).structured_content
                    assert len(json.dumps(page).encode()) < 16000
                    ids.extend(int(item["id"]) for item in page["items"])
                    token = page["continuation_token"]
                    if not token:
                        break
                assert ids == list(range(1000))

    @pytest.mark.asyncio
    async def test_tool_paging_and_missing_item(self, mock_requests_response):
        from fastmcp import Client
        from fastmcp.exceptions import ToolError

        from ms_fabric_mcp_server import create_fabric_server
        from ms_fabric_mcp_server.client import FabricClient

        workspace = mock_requests_response(
            200, {"value": [{"id": "ws", "displayName": "Lab"}]}
        )
        first = mock_requests_response(200, {"value": [], "continuationToken": "a+b"})
        last = mock_requests_response(
            200, {"value": [{"id": "nb", "displayName": "Clean", "type": "Notebook"}]}
        )

        def respond(method, endpoint):
            return {
                "workspaces": workspace,
                "workspaces/ws/items?type=Notebook": first,
                "workspaces/ws/items?type=Notebook&continuationToken=a%2Bb": last,
            }[endpoint]

        with patch.object(
            FabricClient, "make_api_request", side_effect=respond
        ) as request:
            async with Client(create_fabric_server()) as client:
                invalid = await client.call_tool(
                    "list_notebook_runs",
                    {
                        "workspace_name": "Lab",
                        "notebook_name": "Clean",
                        "single_page": True,
                        "limit": 1,
                    },
                    raise_on_error=False,
                )
                assert invalid.is_error
                assert invalid.structured_content["error_code"] == "VALIDATION_ERROR"
                request.assert_not_called()
                query = {"workspace_name": "Lab", "item_type": "Notebook"}
                page = await client.call_tool(
                    "list_items", dict(query, single_page=True)
                )
                assert not page.is_error
                assert page.structured_content["continuation_token"] == "a+b"
                page = await client.call_tool(
                    "list_items", dict(query, continuation_token="a+b")
                )
                assert page.structured_content["continuation_token"] is None
                assert page.structured_content["items"][0]["id"] == "nb"
                request.assert_called_with(
                    "GET", "workspaces/ws/items?type=Notebook&continuationToken=a%2Bb"
                )
                missing = dict(query, item_name="Missing")
                failure = await client.call_tool(
                    "get_item", missing, raise_on_error=False
                )
                assert failure.is_error
                assert failure.structured_content["error_code"] == "ITEM_NOT_FOUND"
                with pytest.raises(ToolError, match="Missing"):
                    await client.call_tool("get_item", missing)

    @pytest.mark.asyncio
    async def test_pending_pipeline_exposes_receipt(self):
        from fastmcp import Client

        from ms_fabric_mcp_server import create_fabric_server
        from ms_fabric_mcp_server.client.exceptions import \
            FabricOperationPendingError
        from ms_fabric_mcp_server.services import FabricPipelineService

        with (
            patch.object(
                FabricPipelineService,
                "update_pipeline_definition",
                side_effect=FabricOperationPendingError("op-1", 42),
            ),
            patch(
                "ms_fabric_mcp_server.services.FabricWorkspaceService.resolve_workspace_id",
                return_value="ws",
            ),
            patch(
                "ms_fabric_mcp_server.services.FabricWorkspaceService.get_workspace_by_id"
            ),
            patch("ms_fabric_mcp_server.services.FabricItemService.get_item_by_name"),
        ):
            async with Client(create_fabric_server()) as client:
                response = await client.call_tool(
                    "update_pipeline_definition",
                    {
                        "workspace_name": "Lab",
                        "pipeline_name": "Sales",
                        "pipeline_content_json": {"properties": {}},
                    },
                    raise_on_error=False,
                )
        assert response.is_error
        assert response.structured_content["error_code"] == "OPERATION_PENDING"
        assert response.structured_content["operation_id"] == "op-1"
        assert response.structured_content["retry_after"] == 42

    def test_create_fabric_server_defaults(self):
        """Factory uses env defaults when no overrides provided."""
        from ms_fabric_mcp_server import server

        mcp = Mock()

        def getenv(key, default=None):
            values = {
                "MCP_LOG_LEVEL": "WARNING",
                "MCP_SERVER_NAME": "TestServer",
            }
            return values.get(key, default)

        with (
            patch("ms_fabric_mcp_server.server.load_dotenv") as load_dotenv,
            patch(
                "ms_fabric_mcp_server.server.os.getenv", side_effect=getenv
            ) as getenv_mock,
            patch("ms_fabric_mcp_server.server.logging.basicConfig") as basic_config,
            patch("ms_fabric_mcp_server.server.FastMCP", return_value=mcp) as fastmcp,
            patch(
                "ms_fabric_mcp_server.server.register_fabric_tools"
            ) as register_tools,
        ):
            result = server.create_fabric_server()

        load_dotenv.assert_called_once_with()
        getenv_mock.assert_any_call("MCP_LOG_LEVEL", "INFO")
        getenv_mock.assert_any_call("MCP_SERVER_NAME", "ms-fabric-mcp-server")
        basic_config.assert_called_once()
        fastmcp.assert_called_once_with("TestServer")
        register_tools.assert_called_once_with(mcp)
        assert result is mcp

    def test_create_fabric_server_overrides(self):
        """Factory honors explicit name and log level."""
        from ms_fabric_mcp_server import server

        mcp = Mock()

        with (
            patch("ms_fabric_mcp_server.server.load_dotenv"),
            patch("ms_fabric_mcp_server.server.os.getenv") as getenv_mock,
            patch("ms_fabric_mcp_server.server.logging.basicConfig") as basic_config,
            patch("ms_fabric_mcp_server.server.FastMCP", return_value=mcp) as fastmcp,
            patch(
                "ms_fabric_mcp_server.server.register_fabric_tools"
            ) as register_tools,
        ):
            result = server.create_fabric_server(name="Custom", log_level="DEBUG")

        getenv_mock.assert_not_called()
        basic_config.assert_called_once()
        fastmcp.assert_called_once_with("Custom")
        register_tools.assert_called_once_with(mcp)
        assert result is mcp
