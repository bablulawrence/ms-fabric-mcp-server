"""Fabric tools with explicit IDs and previewable definition edits."""

from uuid import UUID

from fastmcp import FastMCP

from ..services.definitions import DefinitionEditor
from ..services.pipeline_edit import extend_pipeline
from ..services.resolver import ResourceResolver
from .base import handle_tool_errors


def register_workflow_tools(
    mcp: FastMCP, resolver: ResourceResolver, editor: DefinitionEditor
) -> None:
    @mcp.tool(title="Resolve Fabric Item")
    @handle_tool_errors
    def resolve_item(
        workspace_name: str, item_name: str, item_type: str, refresh: bool = False
    ) -> dict:
        """Resolve exact names to IDs. Use refresh to bypass the 30 second read cache."""
        workspace, item = resolver.resolve(
            workspace_name, item_name, item_type, refresh
        )
        return {
            "status": "success",
            "workspace_id": workspace,
            "item_id": item,
            "item_type": item_type,
        }

    @mcp.tool(title="Edit Pipeline")
    @handle_tool_errors
    def edit_pipeline(
        workspace_id: UUID,
        pipeline_id: UUID,
        activities: list[dict] | None = None,
        dependencies: dict[str, list[str]] | None = None,
        preview: bool = True,
        expected_version: str | None = None,
    ) -> dict:
        """Add complete Fabric activity objects in one edit. Map each dependent activity to its prerequisite names in dependencies. Preview first, then pass the version as expected_version with preview=false. No atomic protection against external writes."""
        return editor.edit(
            str(workspace_id),
            str(pipeline_id),
            "pipeline-content.json",
            lambda content: extend_pipeline(
                content, activities or [], dependencies or {}
            ),
            preview,
            expected_version,
        )
