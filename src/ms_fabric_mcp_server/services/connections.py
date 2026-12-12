"""Safe projection, testing, schema discovery and cloud creation for Fabric connections."""

import os
import re
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from ..client.exceptions import FabricError, FabricValidationError

_ENV_VAR_RE = re.compile(r"^FABRIC_CONN_[A-Z0-9_]+$")

_CONNECTION_FIELDS = (
    "id",
    "displayName",
    "connectivityType",
    "gatewayId",
    "privacyLevel",
    "connectionId",
)

_GATEWAY_FIELDS = (
    "id",
    "displayName",
    "type",
    "version",
    "numberOfMemberGateways",
)

_REQUIRED_ENV_FIELDS: dict[str, tuple[str, ...]] = {
    "Anonymous": (),
    "WorkspaceIdentity": (),
    "Basic": ("username", "password"),
    "Key": ("key",),
    "SharedAccessSignature": ("token",),
    "ServicePrincipal": (
        "tenantId",
        "servicePrincipalClientId",
        "servicePrincipalSecret",
    ),
}


def _sanitize_path(value: Any) -> Any:
    """Strip userinfo, query tokens and fragments from URL-shaped connection paths."""
    if not isinstance(value, str):
        return value
    parsed = urlsplit(value)
    if parsed.scheme.lower() in ("http", "https") and parsed.netloc:
        host = parsed.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        netloc = f"{host}:{parsed.port}" if parsed.port else host
        return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
    return value


def project_connection(row: dict[str, Any]) -> dict[str, Any]:
    """Return non-secret connection metadata including connector type and sanitized target path."""
    entry = {k: v for k, v in row.items() if k in _CONNECTION_FIELDS}
    details = row.get("connectionDetails")
    if isinstance(details, dict):
        if details.get("type") is not None:
            entry["connection_type"] = details["type"]
        if details.get("path") is not None:
            entry["connection_path"] = _sanitize_path(details["path"])
    creds = row.get("credentialDetails")
    if isinstance(creds, dict) and creds.get("credentialType") is not None:
        entry["credential_type"] = creds["credentialType"]
    return entry


def project_test_result(connection_id: str, data: dict[str, Any]) -> dict[str, Any]:
    """Project testConnection response into verified Online/Offline status and upstream errors."""
    status = data.get("status") if isinstance(data, dict) else None
    if status not in ("Online", "Offline"):
        raise FabricError(
            f"Connection test for {connection_id} completed without an Online/Offline status. "
            "Inspect the connection before retrying."
        )
    errors = []
    for err in data.get("errors") or []:
        if isinstance(err, dict):
            errors.append(
                {
                    "error_code": err.get("errorCode"),
                    "message": err.get("message"),
                    "is_retriable": err.get("isRetriable"),
                }
            )
    return {
        "status": "success",
        "connection_id": connection_id,
        "connection_status": status,
        "errors": errors,
    }


def project_gateway(row: dict[str, Any]) -> dict[str, Any]:
    """Return gateway metadata without exposing its RSA publicKey."""
    return {k: v for k, v in row.items() if k in _GATEWAY_FIELDS}


def _project_type_detail(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": row.get("type"),
        "creation_methods": row.get("creationMethods") or [],
        "supported_credential_types": row.get("supportedCredentialTypes") or [],
        "supported_encryption_types": row.get("supportedConnectionEncryptionTypes")
        or [],
        "supports_skip_test_connection": row.get("supportsSkipTestConnection"),
    }


def _project_type_summary(row: dict[str, Any]) -> dict[str, Any]:
    methods = [
        m.get("name")
        for m in (row.get("creationMethods") or [])
        if isinstance(m, dict) and m.get("name")
    ]
    return {
        "type": row.get("type"),
        "creation_methods": methods,
        "supported_credential_types": row.get("supportedCredentialTypes") or [],
    }


def list_supported_connection_types(
    client: Any,
    connection_type: str | None = None,
    gateway_id: str | None = None,
    continuation_token: str | None = None,
) -> dict[str, Any]:
    """List one page of supported connection types or return full schema for one type."""
    if connection_type is not None and not connection_type.strip():
        raise FabricValidationError(
            "connection_type", "", "Provide a nonblank connection_type or omit it"
        )
    if connection_type and continuation_token is not None:
        raise FabricValidationError(
            "continuation_token",
            "",
            "Do not combine connection_type filter with continuation_token",
        )
    endpoint = "connections/supportedConnectionTypes"
    if gateway_id:
        endpoint += f"?gatewayId={gateway_id}"
    if connection_type:
        wanted = connection_type.strip().casefold()
        matches = []
        for rows, _ in client.iter_pages(endpoint):
            for row in rows:
                if str(row.get("type", "")).casefold() == wanted:
                    matches.append(_project_type_detail(row))
        if not matches:
            raise FabricValidationError(
                "connection_type",
                connection_type,
                f"No supported connection type named '{connection_type}'",
            )
        return {"status": "success", "entries": matches}
    rows, next_token = next(client.iter_pages(endpoint, continuation_token))
    return {
        "status": "success",
        "entries": [_project_type_summary(r) for r in rows],
        "continuation_token": next_token,
    }


def build_cloud_connection_payload(
    *,
    display_name: str | None,
    connection_type: str | None,
    creation_method: str | None,
    parameters: list[dict[str, Any]] | None,
    credential_type: str | None,
    privacy_level: str,
    connection_encryption: str,
    skip_test_connection: bool,
    credential_env_vars: dict[str, str] | None,
) -> dict[str, Any]:
    """Validate and construct a ShareableCloud POST /connections payload without echoing secrets."""
    for field, value in (
        ("display_name", display_name),
        ("connection_type", connection_type),
        ("creation_method", creation_method),
        ("credential_type", credential_type),
    ):
        if not isinstance(value, str) or not value.strip():
            raise FabricValidationError(field, "", f"{field} is required")

    if credential_type == "OAuth2":
        raise FabricValidationError(
            "credential_type",
            "OAuth2",
            "Interactive OAuth2 connections require browser sign-in in Fabric Portal (Manage Connections and Gateways).",
        )
    if credential_type not in _REQUIRED_ENV_FIELDS:
        raise FabricValidationError(
            "credential_type",
            credential_type,
            f"Unsupported credential_type. Supported: {', '.join(_REQUIRED_ENV_FIELDS)}",
        )

    if parameters is None or not isinstance(parameters, list):
        raise FabricValidationError(
            "parameters", "", "Provide a list of connection parameter objects"
        )
    clean_params = []
    for entry in parameters:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("name"), str)
            or not entry["name"].strip()
            or not isinstance(entry.get("dataType"), str)
            or not entry["dataType"].strip()
            or entry.get("value") is None
        ):
            raise FabricValidationError(
                "parameters",
                "",
                "Each parameter requires name, dataType and value (inspect action='types' first)",
            )
        clean_params.append(
            {
                "name": entry["name"].strip(),
                "dataType": entry["dataType"].strip(),
                "value": entry["value"],
            }
        )

    required_fields = _REQUIRED_ENV_FIELDS[credential_type]
    env_map = credential_env_vars or {}
    if not required_fields:
        if env_map:
            raise FabricValidationError(
                "credential_env_vars",
                "",
                f"{credential_type} connections do not accept credential_env_vars",
            )
        credentials: dict[str, Any] = {"credentialType": credential_type}
    else:
        if not isinstance(env_map, dict) or set(env_map.keys()) != set(required_fields):
            raise FabricValidationError(
                "credential_env_vars",
                "",
                f"{credential_type} requires credential_env_vars mapping exact keys: {', '.join(required_fields)}",
            )
        credentials = {"credentialType": credential_type}
        for key in required_fields:
            var_name = env_map[key]
            if not isinstance(var_name, str) or not _ENV_VAR_RE.fullmatch(var_name):
                raise FabricValidationError(
                    "credential_env_vars",
                    key,
                    f"Credential '{key}' must reference an environment variable matching FABRIC_CONN_<NAME>",
                )
            secret = os.environ.get(var_name)
            if not secret:
                raise FabricValidationError(
                    "credential_env_vars",
                    key,
                    f"Environment variable '{var_name}' for '{key}' is not set or empty on the MCP host",
                )
            credentials[key] = secret

    return {
        "connectivityType": "ShareableCloud",
        "displayName": display_name.strip(),
        "connectionDetails": {
            "type": connection_type.strip(),
            "creationMethod": creation_method.strip(),
            "parameters": clean_params,
        },
        "privacyLevel": privacy_level,
        "credentialDetails": {
            "singleSignOnType": "None",
            "connectionEncryption": connection_encryption,
            "skipTestConnection": bool(skip_test_connection),
            "credentials": credentials,
        },
    }
