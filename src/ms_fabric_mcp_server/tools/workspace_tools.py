# ABOUTME: Workspace management MCP tools for Microsoft Fabric.
# ABOUTME: Provides list_workspaces tool.
"""Workspace management MCP tools.

This module provides MCP tools for Microsoft Fabric workspace operations including
listing workspaces.
"""

import logging
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from fastmcp import FastMCP

from ..services import FabricWorkspaceService
from .base import (format_error_response, format_success_response,
                   handle_tool_errors, log_tool_invocation)

logger = logging.getLogger(__name__)


def register_workspace_tools(mcp: "FastMCP", workspace_service: FabricWorkspaceService):
    """Register workspace management MCP tools.

    This function registers workspace-related tools:
    - list_workspaces: List all accessible workspaces

    Args:
        mcp: FastMCP server instance to register tools on.
        workspace_service: Initialized FabricWorkspaceService instance.

    Example:
        ```python
        from ms_fabric_mcp_server.client import FabricConfig, FabricClient
        from ms_fabric_mcp_server.services import FabricWorkspaceService
        from ms_fabric_mcp_server.tools import register_workspace_tools

        config = FabricConfig.from_environment()
        client = FabricClient(config)
        workspace_service = FabricWorkspaceService(client)

        register_workspace_tools(mcp, workspace_service)
        ```
    """

    @mcp.tool(title="List Workspaces")
    @handle_tool_errors
    def list_workspaces(
        single_page: bool = False, continuation_token: Optional[str] = None
    ) -> dict:
        """List all accessible Fabric workspaces.

        Returns a list of all workspaces the authenticated user has access to,
        including workspace ID, name, description, type, state, and capacity ID.

        Parameters:
            single_page: Return one Fabric page with a continuation_token, null at the end.
            continuation_token: Resume with the next page instead of listing all workspaces.

        Returns:
            Dictionary with status, workspace_count, and list of workspaces.
            Each workspace contains: id, display_name, description, type, state, capacity_id.

        Example:
            ```python
            result = list_workspaces()
            ```
        """
        log_tool_invocation("list_workspaces")
        logger.info("Listing all workspaces")

        paged = single_page or continuation_token is not None
        if paged:
            workspaces, next_token = next(
                workspace_service.iter_workspace_pages(continuation_token)
            )
        else:
            workspaces = workspace_service.list_workspaces()

        result = {
            "status": "success",
            "workspace_count": len(workspaces),
            **({"continuation_token": next_token} if paged else {}),
            "workspaces": [
                {
                    "id": ws.id,
                    "display_name": ws.display_name,
                    "description": ws.description,
                    "type": ws.type,
                    "state": ws.state,
                    "capacity_id": ws.capacity_id,
                }
                for ws in workspaces
            ],
        }

        logger.info(f"Found {len(workspaces)} workspaces")
        return result

    logger.info("Workspace tools registered successfully (1 tool)")
