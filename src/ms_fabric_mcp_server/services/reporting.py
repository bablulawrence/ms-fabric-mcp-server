"""Additive model and report edits, preserving existing objects."""

from copy import deepcopy
from typing import Any

from ..client.exceptions import FabricValidationError
from .definitions import same_json


def _normalize_expression(value: Any) -> Any:
    if isinstance(value, list) and all(isinstance(v, str) for v in value):
        value = "\n".join(value)
    return value.replace("\r\n", "\n") if isinstance(value, str) else value


def contains_fields(
    actual: Any,
    requested: Any,
    strict: bool = False,
    field: str = "",
    path: tuple[str, ...] = (),
) -> bool:
    """Permit generated lineage tags, not changes to unrelated model properties."""
    if field == "expression":
        actual, requested = _normalize_expression(actual), _normalize_expression(
            requested
        )
    if isinstance(requested, dict):
        if not isinstance(actual, dict):
            return False
        if strict:
            extras = actual.keys() - requested.keys() - {"lineageTag"}
            if (
                path == ("sections", "[]", "visualContainers", "[]")
                and "z" in extras
                and type(actual["z"]) in (int, float)
                and actual["z"] == 0
            ):
                extras = extras - {"z"}
            if extras - {"annotations"} or (
                "annotations" in extras
                and not contains_fields(
                    actual["annotations"],
                    [],
                    True,
                    "annotations",
                    path + ("annotations",),
                )
            ):
                return False
        return all(
            k in actual and contains_fields(actual[k], v, strict, k, path + (k,))
            for k, v in requested.items()
        )
    if isinstance(requested, list):
        if not isinstance(actual, list):
            return False
        # Fabric can return sections out of array order. The ordinal controls display.
        if (not strict or field in ("annotations", "sections")) and all(
            isinstance(x, dict) and isinstance(x.get("name"), str)
            for x in requested + actual
        ):
            have = {x["name"]: x for x in actual}
            want = {x["name"]: x for x in requested}
            if len(have) != len(actual) or len(want) != len(requested):
                return False
            allowed_extras = (
                {"PBI_Id", "PBI_QueryOrder"} if field == "annotations" else set()
            )
            if strict and (have.keys() - want.keys() - allowed_extras):
                return False
            return all(
                k in have
                and contains_fields(have[k], v, strict, "", path + ("[]",))
                for k, v in want.items()
            )
        return len(actual) == len(requested) and all(
            contains_fields(a, b, strict, "", path + ("[]",))
            for a, b in zip(actual, requested)
        )
    if type(actual) in (int, float) and type(requested) in (int, float):
        return actual == requested
    return same_json({"value": actual}, {"value": requested})


def _add(rows: list[dict], entry: dict, label: str, changes: list[str]) -> None:
    name = entry.get("name")
    if not isinstance(name, str) or not name.strip():
        raise FabricValidationError(label, "", "Each object requires a name")
    prior = next((r for r in rows if r["name"].casefold() == name.casefold()), None)
    if prior is not None:
        if not contains_fields(prior, entry):
            reason = (
                "Measure already exists with different properties. Use measure_updates on "
                "edit_semantic_model to change an existing measure's expression while preserving "
                "its lineageTag and formatting."
                if label == "measure"
                else "Object exists with different properties"
            )
            raise FabricValidationError(label, name, reason)
        return
    rows.append(entry)
    changes.append(f"Add {label} {name}")


def extend_model(
    bim: dict,
    tables: list[dict],
    relationships: list[dict],
    measures: dict[str, list[dict]],
    expressions: list[dict],
    measure_updates: dict[str, dict[str, str]] | None = None,
) -> list[str]:
    model = bim["model"]
    changes = []
    measure_updates = measure_updates or {}
    if not any((tables, relationships, measures, expressions, measure_updates)):
        raise FabricValidationError(
            "batch", "", "Supply model additions or measure updates"
        )
    tables = deepcopy(tables)
    measures = deepcopy(measures)
    for entry in tables:
        inline = entry.pop("measures", [])
        if inline:
            measures.setdefault(entry["name"], []).extend(inline)
    for key, entries in (("expressions", expressions), ("tables", tables)):
        for entry in entries:
            _add(model.setdefault(key, []), deepcopy(entry), key, changes)
    index = {t["name"]: t for t in model.get("tables", [])}
    for rel in relationships:
        for side in ("from", "to"):
            table = index.get(rel.get(side + "Table"))
            if not table or not any(
                col["name"] == rel.get(side + "Column")
                for col in table.get("columns", [])
            ):
                raise FabricValidationError(
                    "relationship", side, "Unknown relationship table or column"
                )
        _add(model.setdefault("relationships", []), rel, "relationship", changes)
    added_measures: set[tuple[str, str]] = set()
    for table_name, group in measures.items():
        if table_name not in index or not group:
            raise FabricValidationError(
                "measures",
                table_name,
                "Expected a known table and nonempty measure list",
            )
        for entry in group:
            if not entry.get("expression"):
                raise FabricValidationError(
                    "measure", table_name, "A DAX expression is required"
                )
            _add(
                index[table_name].setdefault("measures", []), entry, "measure", changes
            )
            added_measures.add((table_name, entry["name"].casefold()))
    for table_name, updates in measure_updates.items():
        if table_name not in index or not isinstance(updates, dict) or not updates:
            raise FabricValidationError(
                "measure_updates",
                table_name,
                "Expected a known table and nonempty measure updates map",
            )
        seen: set[str] = set()
        existing = index[table_name].get("measures", [])
        for measure_name, expression in updates.items():
            if not isinstance(measure_name, str) or not measure_name.strip():
                raise FabricValidationError(
                    "measure_updates", "", "Each updated measure requires a name"
                )
            if not isinstance(expression, str) or not expression.strip():
                raise FabricValidationError(
                    "measure_updates",
                    measure_name,
                    "A nonblank DAX expression is required",
                )
            key = measure_name.casefold()
            if key in seen:
                raise FabricValidationError(
                    "measure_updates",
                    measure_name,
                    "Duplicate measure update ignoring case",
                )
            if (table_name, key) in added_measures:
                raise FabricValidationError(
                    "measure_updates",
                    measure_name,
                    "Do not supply the same measure in both measures and measure_updates",
                )
            seen.add(key)
            target = next(
                (m for m in existing if m.get("name", "").casefold() == key), None
            )
            if target is None:
                raise FabricValidationError(
                    "measure_updates",
                    measure_name,
                    f"Measure '{measure_name}' not found on table '{table_name}'. Use measures to add a new measure.",
                )
            if _normalize_expression(target.get("expression")) == _normalize_expression(
                expression
            ):
                continue
            target["expression"] = expression
            changes.append(f"Update measure {table_name}.{target['name']}")
    return changes


def append_sections(report: dict, sections: list[dict]) -> list[str]:
    if not sections:
        raise FabricValidationError(
            "sections", "", "Provide at least one report section"
        )
    changes = []
    for section in sections:
        if not section.get("displayName") or not isinstance(
            section.get("visualContainers"), list
        ):
            raise FabricValidationError(
                "sections", "", "Expected displayName and visualContainers"
            )
        section = deepcopy(section)
        section.pop("ordinal", None)
        prior_count = len(report["sections"])
        _add(report["sections"], section, "section", changes)
        if len(report["sections"]) > prior_count:
            section["ordinal"] = (
                max(
                    (
                        s.get("ordinal", i)
                        for i, s in enumerate(report["sections"][:-1])
                    ),
                    default=-1,
                )
                + 1
            )
    return changes
