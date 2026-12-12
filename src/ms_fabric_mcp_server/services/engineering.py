"""Metadata discovery and targeted notebook changes."""

from urllib.parse import quote, urlencode

from ..client.exceptions import FabricValidationError
from .lakehouse_files import FabricLakehouseFileService


def delta_metadata(
    files: FabricLakehouseFileService,
    workspace: str,
    item: str,
    schema: str | None,
    table: str | None,
    token: str | None,
) -> dict:
    root = f"https://onelake.table.fabric.microsoft.com/delta/{workspace}/{item}/api/2.1/unity-catalog"
    if table is not None:
        if not schema or not table or token:
            raise FabricValidationError(
                "table", table, "Provide a schema and table without a page token"
            )
        name = quote(f"{item}.{schema}.{table}", safe="")
        data = files._request("GET", f"{root}/tables/{name}").json()
        return {
            "status": "success",
            "table": data["name"],
            "columns": data.get("columns") or [],
        }
    kind = "tables" if schema else "schemas"
    params = {"catalog_name": item}
    if schema:
        params["schema_name"] = schema
    if token:
        params["page_token"] = token
    data = files._request("GET", f"{root}/{kind}?{urlencode(params)}").json()
    return {
        "status": "success",
        kind: [row["name"] for row in (data.get(kind) or [])],
        "continuation_token": data.get("next_page_token"),
    }


def replace_sources(notebook: dict, replacements: dict[str, str]) -> list[str]:
    cells = notebook["cells"]
    changes = []
    if not replacements:
        raise FabricValidationError(
            "replacements", "", "Provide cell indexes and replacement sources"
        )
    for key, text in replacements.items():
        if (
            not key.isascii()
            or not key.isdecimal()
            or len(key) > 10
            or str(int(key)) != key
            or int(key) >= len(cells)
        ):
            raise FabricValidationError(
                "cell", key, "Use a zero based cell index from the current notebook"
            )
        cell = cells[int(key)]
        if "".join(cell["source"]) == text:
            continue
        cell["source"] = (
            text.splitlines(keepends=True) if isinstance(cell["source"], list) else text
        )
        if cell["cell_type"] == "code":
            cell["execution_count"] = None
            cell["outputs"] = []
        changes.append(f"Replace {cell['cell_type']} cell {key}")
    return changes
