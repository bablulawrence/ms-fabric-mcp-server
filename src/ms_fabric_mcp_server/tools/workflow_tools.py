"""Fabric tools with explicit IDs and previewable definition edits."""

from typing import Annotated
from uuid import UUID

from fastmcp import FastMCP
from pydantic import Field

from ..services.definitions import DefinitionEditor
from ..services.pipeline_edit import PipelineCopy, extend_pipeline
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
        """Resolve exact names to IDs. For pipelines use item_type="DataPipeline". Use refresh to bypass the 30 second read cache."""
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
        dependencies: (
            dict[str, Annotated[list[str], Field(min_length=1)]] | None
        ) = None,
        preview: bool = True,
        expected_version: str | None = None,
        copies: list[PipelineCopy] | None = None,
    ) -> dict:
        """Add direct table copies, complete Fabric activities and success dependencies in one write.

        Use copies for direct relational table loads into existing Lakehouse schemas with default policies.
        For Lakehouse-to-Lakehouse reads, prefer a Spark notebook or OneLake shortcut, or pass complete activity JSON with source connectionSettings.
        Use activities for complete activity JSON. Dependencies are additive. Map only activities
        gaining prerequisites to nonempty lists of prerequisite names. Omit independent activities.
        Preview first, then repeat with preview=false and the version as expected_version.
        Fabric cannot prevent a concurrent external write.
        """
        additions = [copy.activity(workspace_id) for copy in copies or []]
        return editor.edit(
            str(workspace_id),
            str(pipeline_id),
            "pipeline-content.json",
            lambda content: extend_pipeline(
                content, activities or [], dependencies or {}, copies=additions
            ),
            preview,
            expected_version,
        )
