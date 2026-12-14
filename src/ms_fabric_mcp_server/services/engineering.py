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


_SHUTDOWN_TRAILER = (
    "Calling LA appender",
    "shutdown-hook-",
    "AsyncAppender.close",
    "NEE.TextReaderFactory",
    "NEE.JsonReaderFactory",
    "NEE  ->",
    "End of LogType:",
)
_NOISE_LINES = _SHUTDOWN_TRAILER + (
    "AsyncAppender-Dispatcher-Thread",
    "SecureStoreAsyncAppender",
)
_ERROR_MARKERS = (
    "AnalysisException:",
    "Py4JJavaError:",
    "ImportError:",
    "ModuleNotFoundError:",
    "SyntaxError:",
    "NameError:",
    "AttributeError:",
    "TypeError:",
    "ValueError:",
    "KeyError:",
    "RuntimeError:",
    "ZeroDivisionError:",
    "FileNotFoundError:",
    "SparkException:",
)


def _trim_excerpt(lines: list[str], max_chars: int) -> str | None:
    excerpt = "\n".join(lines).strip()
    if not excerpt or max_chars <= 0:
        return None
    if len(excerpt) <= max_chars:
        return excerpt
    sep = "\n... (truncated) ...\n"
    if max_chars <= len(sep):
        return excerpt[-max_chars:]
    budget = max_chars - len(sep)
    # Locate the first exception line so a long middle stack cannot hide it.
    err_pos = None
    offset = 0
    for line in lines:
        if any(marker in line for marker in _ERROR_MARKERS):
            err_pos = offset
            break
        offset += len(line) + 1
    if err_pos is not None:
        tail_from_err = excerpt[err_pos:]
        if len(tail_from_err) <= budget:
            head_len = budget - len(tail_from_err)
            if head_len > 0:
                return f"{excerpt[:head_len]}{sep}{tail_from_err}"
            return tail_from_err[:max_chars]
        # Exception section itself is longer than budget: keep brief header + exception start.
        head_len = min(budget // 3, err_pos)
        rem = budget - head_len
        if head_len > 0:
            return f"{excerpt[:head_len]}{sep}{tail_from_err[:rem]}"
        return tail_from_err[:max_chars]
    head_len = budget // 2
    tail_len = budget - head_len
    return f"{excerpt[:head_len]}{sep}{excerpt[-tail_len:]}"


def _find_error_lines(lines: list[str]) -> list[str] | None:
    tb_start = None
    for idx in range(len(lines) - 1, -1, -1):
        if "Traceback (most recent call last)" in lines[idx]:
            tb_start = idx - 1 if idx > 0 and lines[idx - 1].startswith("-----") else idx
            break
    if tb_start is not None:
        end = len(lines)
        for idx in range(tb_start + 1, len(lines)):
            if any(noise in lines[idx] for noise in _SHUTDOWN_TRAILER):
                end = idx
                break
        return lines[tb_start:end]

    match_idx = None
    for idx in range(len(lines) - 1, -1, -1):
        line = lines[idx]
        if any(noise in line for noise in _NOISE_LINES):
            continue
        if any(marker in line for marker in _ERROR_MARKERS):
            match_idx = idx
            break
    if match_idx is None:
        return None
    start = match_idx
    for idx in range(match_idx - 1, max(-1, match_idx - 6), -1):
        if any(noise in lines[idx] for noise in _NOISE_LINES):
            break
        start = idx
    end = len(lines)
    for idx in range(match_idx + 1, len(lines)):
        if any(noise in lines[idx] for noise in _NOISE_LINES):
            end = idx
            break
    return lines[start:end]


def extract_error_excerpt(log_content: str, max_chars: int = 4096) -> str | None:
    """Extract the last Python/Spark traceback or exception before Fabric shutdown noise."""
    if not log_content or max_chars <= 0:
        return None
    lines = log_content.splitlines()
    # Identify the shutdown trailer first so teardown errors cannot shadow the notebook failure.
    trailer_idx = len(lines)
    for idx, line in enumerate(lines):
        if any(marker in line for marker in _SHUTDOWN_TRAILER):
            trailer_idx = idx
            break
    chosen = _find_error_lines(lines[:trailer_idx])
    if chosen is None and trailer_idx < len(lines):
        chosen = _find_error_lines(lines)
    if not chosen:
        return None
    return _trim_excerpt(chosen, max_chars)
