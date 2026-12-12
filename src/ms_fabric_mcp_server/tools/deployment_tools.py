"""Definition comparison, controlled import and workspace Git status."""

import json
from pathlib import Path
from uuid import UUID

from fastmcp import FastMCP

from ..client.exceptions import FabricValidationError
from ..services.deployment import DeploymentService, compare, inventory
from .base import handle_tool_errors


def register_deployment_tools(mcp: FastMCP, service: DeploymentService) -> None:
    def read(path: str) -> dict:
        file = Path(path)
        if file.stat().st_size > 128 * 1024 * 1024:
            raise FabricValidationError(
                "bundle", path, "Maximum bundle size is 128 MiB"
            )
        payload = json.loads(file.read_text(encoding="utf-8-sig"))
        if not isinstance(payload, dict):
            raise FabricValidationError("bundle", path, "Expected a bulk export object")
        return payload

    @mcp.tool(title="Export Selected Fabric Definitions")
    @handle_tool_errors
    def export_definitions(
        workspace_id: UUID, item_ids: list[UUID], save_to_path: str
    ) -> dict:
        """Bulk export selected definitions to a new local JSON file. Keep the file private."""
        data = service.export(str(workspace_id), [str(i) for i in item_ids])
        path = Path(save_to_path)
        with path.open("x", encoding="utf-8") as output:
            json.dump(data, output, separators=(",", ":"))
        return {
            "status": "success",
            "file_path": str(path),
            "items": len(data["itemDefinitionsIndex"]),
            "size_bytes": path.stat().st_size,
        }

    @mcp.tool(title="Compare Fabric Definition Bundles")
    @handle_tool_errors
    def compare_definitions(source_path: str, target_path: str) -> dict:
        """Compare selected source items with a target export by logical ID. External references require live preview. Never plans deletions of target items."""
        source, target = read(source_path), read(target_path)
        return {
            "status": "success",
            **compare(
                source,
                target,
                {i.source_id.lower(): i.kind for i in inventory(target).values()},
            ),
        }

    @mcp.tool(title="Preview or Import Fabric Definitions")
    @handle_tool_errors
    def import_definitions(
        workspace_id: UUID,
        bundle_path: str,
        preview: bool = True,
        expected_version: str | None = None,
    ) -> dict:
        """Preview bulk import by default. Review unresolved references and changes. Apply only with preview=false and the reviewed version. No atomic protection against concurrent changes."""
        return service.deploy(
            str(workspace_id), read(bundle_path), preview, expected_version
        )

    @mcp.tool(title="Read Fabric Workspace Git Status")
    @handle_tool_errors
    def get_git_status(workspace_id: UUID) -> dict:
        """Read Git changes and conflicts in a connected workspace. Do not call during a Git update."""
        data = service.client.make_api_request(
            "GET", f"workspaces/{workspace_id}/git/status", wait_for_lro=True
        ).json()
        return {"status": "success", "git": data}
