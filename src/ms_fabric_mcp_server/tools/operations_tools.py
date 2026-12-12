"""Job operations, connection discovery and reporting."""

from typing import Literal
from uuid import UUID

from fastmcp import FastMCP

from ..client.exceptions import FabricValidationError
from ..services.definitions import DefinitionEditor
from ..services.reporting import append_sections, contains_fields, extend_model
from .base import handle_tool_errors


def register_operations_tools(mcp: FastMCP, editor: DefinitionEditor) -> None:
    client = editor.items.client

    def page(endpoint: str, token: str | None, fields: tuple[str, ...]) -> dict:
        rows, next_token = next(client.iter_pages(endpoint, token))
        return {
            "status": "success",
            "entries": [{k: v for k, v in r.items() if k in fields} for r in rows],
            "continuation_token": next_token,
        }

    @mcp.tool(title="List Item Jobs")
    @handle_tool_errors
    def list_item_jobs(
        workspace_id: UUID, item_id: UUID, continuation_token: str | None = None
    ) -> dict:
        """List one page of job IDs, timing, status and failure evidence."""
        return page(
            f"workspaces/{workspace_id}/items/{item_id}/jobs/instances",
            continuation_token,
            (
                "id",
                "itemId",
                "jobType",
                "invokeType",
                "status",
                "startTimeUtc",
                "endTimeUtc",
                "failureReason",
            ),
        )

    @mcp.tool(title="Cancel Item Job")
    @handle_tool_errors
    def cancel_item_job(
        workspace_id: UUID, item_id: UUID, job_instance_id: UUID
    ) -> dict:
        """Request cancellation. Check the job status separately for the terminal state."""
        response = client.make_api_request(
            "POST",
            f"workspaces/{workspace_id}/items/{item_id}/jobs/instances/{job_instance_id}/cancel",
        )
        return {
            "status": "accepted",
            "job_instance_id": str(job_instance_id),
            "retry_after": response.headers.get("Retry-After"),
        }

    @mcp.tool(title="List Fabric Connections")
    @handle_tool_errors
    def list_connections(
        workspace_id: UUID | None = None,
        item_id: UUID | None = None,
        continuation_token: str | None = None,
    ) -> dict:
        """List accessible connection metadata. Supply both IDs to list bindings for one item."""
        if bool(workspace_id) != bool(item_id):
            raise FabricValidationError("item_id", "", "Supply both IDs or neither")
        url = (
            f"workspaces/{workspace_id}/items/{item_id}/connections"
            if item_id
            else "connections"
        )
        return page(
            url,
            continuation_token,
            (
                "id",
                "displayName",
                "connectivityType",
                "gatewayId",
                "privacyLevel",
                "connectionId",
            ),
        )

    @mcp.tool(title="Manage Item Schedules")
    @handle_tool_errors
    def item_schedules(
        workspace_id: UUID,
        item_id: UUID,
        job_type: str,
        action: Literal["list", "create", "update", "delete"] = "list",
        schedule_id: UUID | None = None,
        configuration: dict | None = None,
        enabled: bool | None = None,
        continuation_token: str | None = None,
    ) -> dict:
        """List one page or explicitly change a schedule. Create/update require enabled and a full Fabric schedule configuration. Update/delete require schedule_id."""
        if not job_type.isascii() or not job_type.isalnum():
            raise FabricValidationError(
                "job_type", job_type, "Use the Fabric job type name"
            )
        if (action in ("update", "delete")) != (schedule_id is not None) or (
            action != "list" and continuation_token is not None
        ):
            raise FabricValidationError(
                "action", action, "Invalid schedule ID or token for this action"
            )
        url = f"workspaces/{workspace_id}/items/{item_id}/jobs/{job_type}/schedules"
        if schedule_id:
            url += f"/{schedule_id}"
        if action in ("list", "delete") and (
            configuration is not None or enabled is not None
        ):
            raise FabricValidationError(
                "action", action, "Configuration is only for create or update"
            )
        if action == "list":
            return page(
                url, continuation_token, ("id", "enabled", "configuration", "jobType")
            )
        if action == "delete":
            client.make_api_request("DELETE", url)
            return {"status": "success", "deleted_schedule_id": str(schedule_id)}
        if not configuration or enabled is None:
            raise FabricValidationError(
                "configuration", "", "Specify enabled and configuration"
            )
        result = client.make_api_request(
            "POST" if action == "create" else "PATCH",
            url,
            payload={"enabled": enabled, "configuration": configuration},
        ).json()
        return {
            "status": "success",
            "schedule_id": result["id"],
            "enabled": result["enabled"],
        }

    @mcp.tool(title="Edit Semantic Model")
    @handle_tool_errors
    def edit_semantic_model(
        workspace_id: UUID,
        semantic_model_id: UUID,
        tables: list[dict] | None = None,
        relationships: list[dict] | None = None,
        measures: dict[str, list[dict]] | None = None,
        expressions: list[dict] | None = None,
        preview: bool = True,
        expected_version: str | None = None,
        measure_updates: dict[str, dict[str, str]] | None = None,
    ) -> dict:
        """Add named TMSL objects or update existing measure DAX expressions in place. Key measures and measure_updates ({table: {measure: dax}}) by table name. measure_updates preserves lineageTag, formatting, folder and unrelated content without uploading the full model. Preview first, then pass expected_version and preview=false. Refresh and query DAX separately."""
        return editor.edit(
            str(workspace_id),
            str(semantic_model_id),
            "model.bim",
            lambda bim: extend_model(
                bim,
                tables or [],
                relationships or [],
                measures or {},
                expressions or [],
                measure_updates or {},
            ),
            preview,
            expected_version,
            "TMSL",
            lambda actual, desired: contains_fields(actual, desired, strict=True),
        )

    @mcp.tool(title="Get Report Definition")
    @handle_tool_errors
    def get_report_definition(
        workspace_id: UUID, report_id: UUID, include_content: bool = False
    ) -> dict:
        """List report definition parts. Set include_content to return the full inline definition."""
        definition = editor.items.get_item_definition(str(workspace_id), str(report_id))
        paths = [p["path"] for p in definition["definition"]["parts"]]
        if "definition.pbir" not in paths:
            raise FabricValidationError(
                "report_id", str(report_id), "Expected a report definition"
            )
        return {
            "status": "success",
            "parts": paths,
            **({"definition": definition["definition"]} if include_content else {}),
        }

    @mcp.tool(title="Create Report From Definition")
    @handle_tool_errors
    def create_report(workspace_id: UUID, display_name: str, definition: dict) -> dict:
        """Create a report using a Fabric definition object with inline parts and a definition.pbir binding."""
        parts = definition.get("parts")
        if not isinstance(parts, list) or not all(
            isinstance(p, dict)
            and isinstance(p.get("path"), str)
            and p["path"]
            and isinstance(p.get("payload"), str)
            and p.get("payloadType") == "InlineBase64"
            for p in parts
        ):
            raise FabricValidationError(
                "parts", "", "Expected a list of inline report parts"
            )
        paths = {p["path"] for p in parts}
        if (
            not display_name.strip()
            or "definition.pbir" not in paths
            or len(paths) != len(parts)
        ):
            raise FabricValidationError(
                "definition", "", "Expected a name and definition.pbir binding"
            )
        definition = {
            **definition,
            "parts": [p for p in parts if p["path"] != ".platform"],
        }
        created = editor.items.create_item(
            str(workspace_id),
            {"displayName": display_name, "type": "Report", "definition": definition},
        )
        return {
            "status": "success",
            "report_id": created.id,
            "workspace_id": str(workspace_id),
        }

    @mcp.tool(title="Add Report Pages")
    @handle_tool_errors
    def add_report_pages(
        workspace_id: UUID,
        report_id: UUID,
        sections: list[dict],
        preview: bool = True,
        expected_version: str | None = None,
    ) -> dict:
        """Append named sections to a report.json report, preserving other pages. Not for split PBIR. Apply with preview=false and expected_version."""
        return editor.edit(
            str(workspace_id),
            str(report_id),
            "report.json",
            lambda doc: append_sections(doc, sections),
            preview,
            expected_version,
            verify=lambda actual, desired: contains_fields(
                actual, desired, strict=True
            ),
        )
