"""Apply additive changes to a pipeline without replacing existing activities."""

from copy import deepcopy
from graphlib import CycleError, TopologicalSorter

from ..client.exceptions import FabricValidationError
from .definitions import same_json


def extend_pipeline(
    content: dict, activities: list[dict], dependencies: dict[str, list[str]]
) -> list[str]:
    def invalid(reason: str) -> FabricValidationError:
        return FabricValidationError("activities", "batch", reason)

    existing = content.get("properties", {}).get("activities", [])
    if not isinstance(existing, list) or not (activities or dependencies):
        raise invalid("Expected a pipeline and at least one activity or dependency")
    by_name = {}
    changes = []
    additions = set()
    for group, adding in ((existing, False), (activities, True)):
        for activity in group:
            if not isinstance(activity, dict) or not isinstance(
                activity.get("dependsOn", []), list
            ):
                raise invalid(
                    "Each activity must be an object with an optional dependsOn array"
                )
            name = activity.get("name")
            if (
                not isinstance(name, str)
                or not name.strip()
                or not isinstance(activity.get("type"), str)
                or not activity["type"].strip()
            ):
                raise invalid("Each activity needs a name and type")
            if name in additions or (not adding and name in by_name):
                raise invalid(f"Duplicate activity: {name}")
            seen = set()
            for edge in activity.get("dependsOn", []):
                if not isinstance(edge, dict) or not isinstance(
                    edge.get("activity"), str
                ):
                    raise invalid(f"Malformed dependency for {name}")
                parent = edge["activity"]
                conditions = edge.get("dependencyConditions")
                if (
                    parent in seen
                    or not isinstance(conditions, list)
                    or not conditions
                    or any(
                        c not in ("Succeeded", "Failed", "Skipped", "Completed")
                        for c in conditions
                    )
                ):
                    raise invalid(f"Invalid dependency on {parent} for {name}")
                if parent in dependencies.get(name, []) and edge != {
                    "activity": parent,
                    "dependencyConditions": ["Succeeded"],
                }:
                    raise invalid(f"Conflicting condition on {parent} -> {name}")
                seen.add(parent)
            if adding:
                additions.add(name)
                if name in by_name:
                    prior = deepcopy(by_name[name])
                    requested = deepcopy(activity)
                    managed = dependencies.get(name, [])
                    for entry in (prior, requested):
                        entry["dependsOn"] = [
                            d
                            for d in entry.get("dependsOn", [])
                            if d.get("activity") not in managed
                        ]
                    if not same_json(prior, requested):
                        raise invalid(
                            f"Conflicting activity: {name}. Existing activities are never overwritten."
                        )
                    continue
                activity = deepcopy(activity)
                existing.append(activity)
                changes.append(f"Add {name}")
            by_name[name] = activity
    if len({n.casefold() for n in by_name}) != len(by_name):
        raise invalid("Activity names must be unique ignoring case")
    if len(existing) > 80:
        raise invalid("The pipeline exceeds 80 activities")
    for target, sources in dependencies.items():
        if target not in by_name or not sources:
            raise invalid(f"Missing target or dependencies for {target}")
        edges = by_name[target].setdefault("dependsOn", [])
        for source in sources:
            edge = {"activity": source, "dependencyConditions": ["Succeeded"]}
            prior = next((e for e in edges if e.get("activity") == source), None)
            if prior is not None and prior != edge:
                raise invalid(f"Conflicting condition on {source} -> {target}")
            if prior is None:
                edges.append(edge)
                changes.append(f"Require {source} before {target}")
    graph = TopologicalSorter()
    for name, activity in by_name.items():
        parents = set()
        for edge in activity.get("dependsOn", []):
            parent = edge.get("activity")
            if (
                parent not in by_name
                or parent in parents
                or not edge.get("dependencyConditions")
            ):
                raise invalid(f"Invalid dependency on {parent} for {name}")
            parents.add(parent)
        graph.add(name, *parents)
    try:
        graph.prepare()
    except CycleError as exc:
        raise invalid(f"Dependency cycle: {exc.args[1]}") from exc
    content.setdefault("properties", {})["activities"] = existing
    return changes
