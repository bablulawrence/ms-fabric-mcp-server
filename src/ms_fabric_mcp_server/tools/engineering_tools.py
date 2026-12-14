"""Engineering discovery, cell editing and bounded run diagnostics."""

from urllib.parse import urlencode
from uuid import UUID

from fastmcp import FastMCP

from ..client.exceptions import FabricValidationError
from ..services.definitions import DefinitionEditor
from ..services.engineering import (
    delta_metadata,
    extract_error_excerpt,
    replace_sources,
)
from ..services.lakehouse_files import FabricLakehouseFileService
from ..services.notebook import FabricNotebookService
from .base import handle_tool_errors


def register_engineering_tools(
    mcp: FastMCP,
    editor: DefinitionEditor,
    files: FabricLakehouseFileService,
    notebooks: FabricNotebookService,
) -> None:
    client = files.client

    @mcp.tool(title="Search OneLake Catalog")
    @handle_tool_errors
    def search_catalog(
        search: str | None = None,
        workspace_id: UUID | None = None,
        page_size: int = 25,
        continuation_token: str | None = None,
    ) -> dict:
        """Find catalog items and tables. Supply just the returned token to continue (preview API)."""
        if continuation_token:
            if search is not None or workspace_id is not None:
                raise FabricValidationError(
                    "continuation_token", "", "Use only the token on later pages"
                )
            body = {"continuationToken": continuation_token}
        else:
            if not 1 <= page_size <= 100:
                raise FabricValidationError(
                    "page_size", str(page_size), "Expected 1 to 100"
                )
            body = {"pageSize": page_size}
            if search:
                body["search"] = search
            if workspace_id:
                body["filter"] = f"WorkspaceId eq '{workspace_id}'"
        data = client.make_api_request("POST", "catalog/search", payload=body).json()
        return {
            "status": "success",
            "entries": data["value"],
            "continuation_token": data.get("continuationToken"),
        }

    @mcp.tool(title="Inspect OneLake Delta Tables")
    @handle_tool_errors
    def inspect_onelake(
        workspace_id: UUID,
        item_id: UUID,
        schema_name: str | None = None,
        table_name: str | None = None,
        continuation_token: str | None = None,
    ) -> dict:
        """List schemas without Spark. Add schema_name to list tables, or both schema_name and table_name for columns."""
        return delta_metadata(
            files,
            str(workspace_id),
            str(item_id),
            schema_name,
            table_name,
            continuation_token,
        )

    @mcp.tool(title="List OneLake Shortcuts")
    @handle_tool_errors
    def list_shortcuts(
        workspace_id: UUID,
        item_id: UUID,
        parent_path: str | None = None,
        continuation_token: str | None = None,
    ) -> dict:
        """List one Fabric page of shortcuts and their target metadata."""
        params = {
            k: v
            for k, v in {
                "parentPath": parent_path,
                "continuationToken": continuation_token,
            }.items()
            if v
        }
        url = f"workspaces/{workspace_id}/items/{item_id}/shortcuts"
        result = client.make_api_request(
            "GET", url + ("?" + urlencode(params) if params else "")
        ).json()
        return {
            "status": "success",
            "shortcuts": result["value"],
            "continuation_token": result.get("continuationToken"),
        }

    @mcp.tool(title="Create OneLake Shortcut")
    @handle_tool_errors
    def create_onelake_shortcut(
        workspace_id: UUID,
        item_id: UUID,
        path: str,
        name: str,
        target_workspace_id: UUID,
        target_item_id: UUID,
        target_path: str,
    ) -> dict:
        """Create an internal OneLake shortcut. Existing shortcuts are not overwritten."""
        if (
            not name.strip()
            or "/" in name
            or not path.strip()
            or not target_path.strip()
        ):
            raise FabricValidationError(
                "name", name, "Provide one name and nonempty parent and target paths"
            )
        body = {
            "path": path,
            "name": name,
            "target": {
                "oneLake": {
                    "workspaceId": str(target_workspace_id),
                    "itemId": str(target_item_id),
                    "path": target_path,
                }
            },
        }
        data = client.make_api_request(
            "POST",
            f"workspaces/{workspace_id}/items/{item_id}/shortcuts?shortcutConflictPolicy=Abort",
            payload=body,
        ).json()
        return {"status": "success", "shortcut": data}

    @mcp.tool(title="Inspect Notebook Cells")
    @handle_tool_errors
    def get_notebook_cells(
        workspace_id: UUID,
        notebook_id: UUID,
        start: int = 0,
        count: int = 10,
        include_source: bool = False,
    ) -> dict:
        """Read up to 50 cells by zero based index. Code cells include saved execution and output counts, never output bodies."""
        if start < 0 or not 1 <= count <= 50:
            raise FabricValidationError(
                "range", str((start, count)), "Use start >= 0 and count from 1 to 50"
            )
        doc, version = editor.inspect(
            str(workspace_id), str(notebook_id), "*.ipynb", "ipynb"
        )
        cells = doc["cells"]
        selected = []
        for i, cell in enumerate(cells[start : start + count], start):
            text = "".join(cell["source"])
            outputs = cell.get("outputs")
            selected.append(
                {
                    "index": i,
                    "type": cell["cell_type"],
                    "characters": len(text),
                    **(
                        {
                            "execution_count": cell.get("execution_count"),
                            "output_count": (
                                len(outputs)
                                if isinstance(outputs, list)
                                else 0 if outputs is None else None
                            ),
                        }
                        if cell["cell_type"] == "code"
                        else {}
                    ),
                    **({"source": text} if include_source else {}),
                }
            )
        return {
            "status": "success",
            "version": version,
            "total_count": len(cells),
            "cells": selected,
        }

    @mcp.tool(title="Edit Notebook Cells")
    @handle_tool_errors
    def edit_notebook_cells(
        workspace_id: UUID,
        notebook_id: UUID,
        replacements: dict[str, str],
        preview: bool = True,
        expected_version: str | None = None,
    ) -> dict:
        """Map zero based index strings to new sources. Clear stale outputs only on changed cells. Apply with preview=false and the preview version."""
        return editor.edit(
            str(workspace_id),
            str(notebook_id),
            "*.ipynb",
            lambda doc: replace_sources(doc, replacements),
            preview,
            expected_version,
            "ipynb",
        )

    @mcp.tool(title="Diagnose Notebook Run")
    @handle_tool_errors
    def diagnose_notebook_run(
        workspace_name: str,
        notebook_name: str,
        job_instance_id: str,
        include_logs: bool = False,
    ) -> dict:
        """Return queue and run times, Spark IDs and failure details. Optionally include error excerpt and recent driver stdout lines."""
        result = notebooks.get_notebook_run_details(
            workspace_name, notebook_name, job_instance_id
        )
        if result.get("error_code") == "SESSION_NOT_FOUND":
            job = client.make_api_request(
                "GET",
                f"workspaces/{result['workspace_id']}/items/{result['notebook_id']}/jobs/instances/{job_instance_id}",
            ).json()
            return {
                "status": "success",
                "session_unavailable": result["message"],
                "summary": {
                    "state": job["status"],
                    "job_instance_id": job_instance_id,
                    "failure_reason": job.get("failureReason"),
                    "start_time_utc": job.get("startTimeUtc"),
                    "end_time_utc": job.get("endTimeUtc"),
                },
            }
        if result["status"] != "success":
            return result
        summary = result["execution_summary"]
        response = {"status": "success", "summary": summary}
        if include_logs and summary.get("spark_application_id"):
            logs = notebooks.driver_logs_for_run(
                result,
                log_type="stdout",
                max_lines=None,
            )
            if logs["status"] == "success":
                raw = logs["log_content"]
                excerpt = extract_error_excerpt(raw)
                if excerpt:
                    response["error_excerpt"] = excerpt
                tail_lines = raw.splitlines()[-80:]
                response["log_tail"] = "\n".join(tail_lines)[-8192:]
            else:
                response["log_error"] = logs["message"]
        return response
