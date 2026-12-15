"""Apply additive changes to a pipeline without replacing existing activities."""

from copy import deepcopy
from graphlib import CycleError, TopologicalSorter
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..client.exceptions import FabricValidationError
from .definitions import same_json
from .pipeline import FabricPipelineService


class PipelineCopy(BaseModel):
    """Direct table copy to a Lakehouse in the pipeline workspace."""

    model_config = ConfigDict(extra="forbid", str_min_length=1)
    name: str
    source_type: str = Field(
        pattern=r"^[A-Za-z][A-Za-z0-9]*Source$",
        description="Exact Fabric source type. Use SqlServerSource for SQL Server, PostgreSqlSource for gateway PostgreSQL and AzurePostgreSqlSource for Azure Database for PostgreSQL.",
    )
    source_connection_id: UUID
    source_schema: str
    source_table: str
    destination_connection_id: UUID
    destination_lakehouse_id: UUID
    destination_schema: str
    destination_table: str
    mode: Literal["Overwrite", "Append"]

    @field_validator("source_type")
    @classmethod
    def schema_aware_source(cls, value: str) -> str:
        if value.casefold() == "lakehousetablesource":
            raise ValueError(
                "Typed copies target external relational sources. For "
                "Lakehouse-to-Lakehouse reads, prefer a Spark notebook or "
                "OneLake shortcut, or supply complete activity JSON with "
                "source connectionSettings."
            )
        return value

    @field_validator(
        "name",
        "source_schema",
        "source_table",
        "destination_schema",
        "destination_table",
    )
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Expected a nonblank name")
        return value

    def activity(self, workspace_id: UUID) -> dict:
        activity = FabricPipelineService._build_copy_activity(
            workspace_id=str(workspace_id),
            source_type=self.source_type,
            source_connection_id=str(self.source_connection_id),
            source_schema=self.source_schema,
            source_table=self.source_table,
            destination_lakehouse_id=str(self.destination_lakehouse_id),
            destination_connection_id=str(self.destination_connection_id),
            destination_table=self.destination_table,
            destination_table_schema=self.destination_schema,
            table_action_option=self.mode,
            apply_v_order=True,
            timeout="0.12:00:00",
            retry=0,
            retry_interval_seconds=30,
        )
        activity["name"] = self.name
        return activity


def extend_pipeline(
    content: dict,
    activities: list[dict],
    dependencies: dict[str, list[str]],
    *,
    copies: list[dict] | None = None,
) -> list[str]:
    def invalid(reason: str) -> FabricValidationError:
        return FabricValidationError("activities", "batch", reason)

    existing = content.get("properties", {}).get("activities", [])
    if not isinstance(existing, list) or not (activities or dependencies or copies):
        raise invalid("Expected a pipeline and at least one activity or dependency")
    by_name = {}
    changes = []
    additions = set()
    for group, adding, typed in (
        (existing, False, False),
        (activities, True, False),
        (copies or [], True, True),
    ):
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
                    # Typed copies specify configuration only. All their edges
                    # are managed separately by the additive dependency map.
                    managed = dependencies.get(name, [])
                    for entry in (prior, requested):
                        entry["dependsOn"] = [
                            d
                            for d in entry.get("dependsOn", [])
                            if not typed and d.get("activity") not in managed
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
        if target not in by_name:
            raise invalid(f"Unknown dependency target: {target}")
        if not sources:
            raise invalid(
                f"Omit {target} from dependencies if it gains no prerequisites"
            )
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
