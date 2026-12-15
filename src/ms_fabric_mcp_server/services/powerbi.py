# ABOUTME: Service for Power BI REST API operations against Fabric semantic models.
# ABOUTME: Provides refresh and DAX query execution helpers.
"""Power BI REST API service for semantic model operations."""

import logging
import time
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

from ms_fabric_mcp_server.client.exceptions import (FabricAPIError,
                                                    FabricError,
                                                    FabricValidationError)
from ms_fabric_mcp_server.client.http_client import FabricClient
from ms_fabric_mcp_server.services.item import FabricItemService
from ms_fabric_mcp_server.services.workspace import FabricWorkspaceService

logger = logging.getLogger(__name__)


class FabricPowerBIService:
    """Service for Power BI REST API operations on semantic models."""

    def __init__(
        self,
        powerbi_client: FabricClient,
        workspace_service: FabricWorkspaceService,
        item_service: FabricItemService,
        refresh_poll_interval: float = 5.0,
        refresh_wait_timeout: int = 1800,
    ):
        self.powerbi_client = powerbi_client
        self.workspace_service = workspace_service
        self.item_service = item_service
        self.refresh_poll_interval = refresh_poll_interval
        self.refresh_wait_timeout = refresh_wait_timeout

    def refresh_semantic_model(
        self,
        workspace_name: str,
        semantic_model_name: Optional[str] = None,
        semantic_model_id: Optional[str] = None,
        refresh_type: Optional[str] = None,
        objects: Optional[list[dict]] = None,
    ) -> Dict[str, Any]:
        """Trigger and wait for a semantic model refresh via Power BI REST API."""
        workspace_id = self.workspace_service.resolve_workspace_id(workspace_name)
        semantic_model = self._resolve_semantic_model(
            workspace_id, semantic_model_name, semantic_model_id
        )

        payload: Dict[str, Any] = {}
        if refresh_type:
            payload["type"] = refresh_type
        if objects:
            payload["objects"] = objects
        if not payload:
            payload = None

        try:
            response = self.powerbi_client.make_powerbi_request(
                "POST",
                f"groups/{workspace_id}/datasets/{semantic_model.id}/refreshes",
                payload=payload,
            )
            path = urlsplit(response.headers.get("Location", "")).path.rstrip("/")
            parent, _, identifier = path.rpartition("/")
            refresh_id = identifier if parent.endswith("/refreshes") else None
            refresh_id = (
                refresh_id
                or response.headers.get("x-ms-request-id")
                or response.headers.get("RequestId")
            )
            if not refresh_id:
                try:
                    data = response.json()
                except ValueError:
                    data = None
                if isinstance(data, dict):
                    refresh_id = data.get("requestId") or data.get("id")
            if not refresh_id:
                raise FabricError(
                    "Power BI did not return a refresh ID. Check refresh history before retrying."
                )

            return self._wait_for_refresh_completion(
                workspace_id,
                semantic_model.id,
                refresh_id=str(refresh_id),
            )
        except FabricError:
            raise
        except Exception as exc:
            raise FabricError(f"Failed to refresh semantic model: {exc}")

    def execute_dax_query(
        self,
        workspace_name: str,
        query: str,
        semantic_model_name: Optional[str] = None,
        semantic_model_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Execute a DAX query via Power BI REST API and return raw response."""
        if not query or not query.strip():
            raise FabricValidationError("query", query or "", "Query cannot be empty")

        workspace_id = self.workspace_service.resolve_workspace_id(workspace_name)
        semantic_model = self._resolve_semantic_model(
            workspace_id, semantic_model_name, semantic_model_id
        )

        payload = {"queries": [{"query": query}]}
        try:
            response = self.powerbi_client.make_powerbi_request(
                "POST",
                f"groups/{workspace_id}/datasets/{semantic_model.id}/executeQueries",
                payload=payload,
            )
            return response.json()
        except FabricAPIError:
            raise
        except Exception as exc:
            raise FabricError(f"Failed to execute DAX query: {exc}")

    def _wait_for_refresh_completion(
        self,
        workspace_id: str,
        dataset_id: str,
        refresh_id: str,
    ) -> Dict[str, Any]:
        deadline = time.monotonic() + self.refresh_wait_timeout
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                response = self.powerbi_client.make_powerbi_request(
                    "GET",
                    f"groups/{workspace_id}/datasets/{dataset_id}/refreshes?$top=5",
                    timeout=remaining,
                )
                data = response.json()
            except (FabricError, ValueError) as exc:
                return {
                    "status": "error",
                    "error_code": "REFRESH_STATUS_UNAVAILABLE",
                    "retry_after": getattr(exc, "retry_after", None),
                    "refresh_id": refresh_id,
                    "refresh_status": "Unknown",
                    "message": f"Cannot confirm refresh {refresh_id}: {exc}. Check history before retrying.",
                }
            entries = data.get("value", []) if isinstance(data, dict) else []
            for entry in entries:
                if refresh_id not in (entry.get("requestId"), str(entry.get("id", ""))):
                    continue
                status = entry.get("status") or entry.get("refreshStatus")
                if status in {
                    "Completed",
                    "Failed",
                    "Cancelled",
                    "Canceled",
                    "Disabled",
                }:
                    return {
                        "refresh_id": refresh_id,
                        "status": "success" if status == "Completed" else "error",
                        "refresh_status": status,
                        "start_time": entry.get("startTime"),
                        "end_time": entry.get("endTime"),
                        "service_exception": entry.get("serviceException")
                        or entry.get("serviceExceptionJson"),
                        "details": entry,
                    }
            time.sleep(
                min(self.refresh_poll_interval, max(0, deadline - time.monotonic()))
            )

        return {
            "refresh_id": refresh_id,
            "status": "error",
            "error_code": "REFRESH_TIMEOUT",
            "refresh_status": "Unknown",
            "message": f"Refresh {refresh_id} has no confirmed outcome. Check its status before retrying.",
        }

    def _resolve_semantic_model(
        self,
        workspace_id: str,
        semantic_model_name: Optional[str],
        semantic_model_id: Optional[str],
    ):
        if semantic_model_id:
            semantic_model = self.item_service.get_item_by_id(
                workspace_id, semantic_model_id
            )
            if semantic_model.type != "SemanticModel":
                raise FabricValidationError(
                    "semantic_model_id",
                    semantic_model_id,
                    f"Item type '{semantic_model.type}' is not SemanticModel",
                )
            return semantic_model

        if not semantic_model_name or not semantic_model_name.strip():
            raise FabricValidationError(
                "semantic_model_name",
                semantic_model_name or "",
                "Semantic model name cannot be empty",
            )

        return self.item_service.get_item_by_name(
            workspace_id, semantic_model_name, "SemanticModel"
        )
