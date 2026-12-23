"""Finding the code for a run: Python loaded in this process, or JSON stored in Postgres."""

from __future__ import annotations

from cadence.errors import WorkflowDrift
from cadence.machine import WorkflowDef
from cadence.pipeline import compile_pipeline
from cadence.registry import Registry
from cadence.store import Store, Workflow


class Catalog:
    def __init__(self, store: Store, registry: Registry) -> None:
        self._store = store
        self._registry = registry
        self._found: dict[tuple[str, int], WorkflowDef] = {}

    async def publish(self, *, allow_drift: bool = False) -> list[Workflow]:
        """Record this process's Python workflows. Returns the versions that are new."""
        added = []
        for workflow in self._registry.workflows:
            row, new = await self._store.register_workflow(
                workflow.name, workflow.definition, workflow.version, allow_drift=allow_drift
            )
            if new:
                added.append(row)
        return added

    async def find(self, name: str, version: int) -> WorkflowDef:
        """The workflow a run was started with. Never a newer one, never a changed one."""
        found = self._found.get((name, version))
        if found is None:
            row = await self._store.get_workflow(name, version)
            if row.definition["kind"] == "code":
                found = self._registry.get_workflow(name, version)
                if found.definition["source_hash"] != row.definition["source_hash"]:
                    raise WorkflowDrift(
                        f"{name} v{version} here is not the {name} v{version} this run started with"
                    )
            else:
                found = compile_pipeline(name, version, row.definition)
            self._found[name, version] = found
        return found
