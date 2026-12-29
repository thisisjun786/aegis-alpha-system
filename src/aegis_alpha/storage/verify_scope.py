"""Verify what changed since a previous verification, and report what each one covered.

A full verification is the default everywhere. ``aas db verify --since REPORT`` checks
the records that are not provably the ones the previous verification already covered,
and falls back to a full one, saying why, whenever that proof is not available.

"Old" is decided under a cursor, the latest completion time of any completed storage
operation when a verification started. A committed generation is old when a completed
promotion or sealed publication of it finished at or before the cursor; a source marker
is old when its own completed import did; a source snapshot is old when its source
marker is (an ``sl:`` link) or when only old generations cite it. Anything else is
verified, so a record this module cannot place costs time and never coverage.

Records are append-only, so recounting the old records under a previous cursor and
finding the previous report's counts proves the old records are exactly the ones that
report covered. A clock that stepped back, a late ``sl:`` link, a quarantined version
or an edited report change a count and land on the full verification.

What a scoped verification does not recheck is the rows, tables and raw files of old
records: damage to them after the previous verification waits for the next full one.
"""

from __future__ import annotations

import json
import sys
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from fractions import Fraction
from typing import TYPE_CHECKING, cast

import duckdb

from aegis_alpha.compute_resources import ComputeBudget, ComputeResourceError, process_memory
from aegis_alpha.data.descriptor_tree import DescriptorTree, DescriptorTreeError
from aegis_alpha.storage import source_library_schema as schema
from aegis_alpha.storage.source_identity import LINK_PREFIX

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path
    from typing import Any

    from aegis_alpha.storage.workspace import Workspace

COVERAGE_FORMAT = "aas-verify-coverage-v1"
_MAX_REPORT_BYTES = 1024 * 1024
_BATCH = 1024
# What SQLite can bind; a larger number in a report is not a count or a time.
_MAX_INTEGER = 2**63 - 1
_COUNTS = ("operations", "generations", "sources", "source_files")


@dataclass(frozen=True, slots=True)
class Coverage:
    """What one verification covered, in a form a later run can count again."""

    installation_id: str
    checked_through_us: int
    operations: int
    generations: int
    sources: int
    source_files: int

    def as_json(self) -> dict[str, object]:
        return {"format": COVERAGE_FORMAT, **asdict(self)}


@dataclass(frozen=True, slots=True)
class Scope:
    """The parts a scoped verification must check as a full one would."""

    generations: frozenset[str]
    sources: frozenset[str]
    snapshots: frozenset[str]


def scope_bytes(scope: Scope) -> int:
    """What a scope holds, to reserve while the verification that uses it runs."""
    return sum(
        _held(identifier)
        for identifiers in (scope.generations, scope.sources, scope.snapshots)
        for identifier in identifiers
    )


def _held(identifier: str) -> int:
    return 2048 + 32 * len(identifier.encode())


@dataclass(frozen=True, slots=True)
class Phases:
    """Each verification phase's wall time and memory, recorded at the same boundaries."""

    sample: Callable[[], dict[str, int]]
    seconds: dict[str, float] = field(default_factory=dict)
    memory: dict[str, dict[str, dict[str, int]]] = field(default_factory=dict)


@contextmanager
def phase(phases: Phases | None, name: str) -> Iterator[None]:
    """Record one verification phase when the caller asked for it.

    Memory is sampled at the start and the end, outside the timed interval.
    """
    if phases is None:
        yield
        return
    before = phases.sample()
    start = time.monotonic()
    yield
    phases.seconds[name] = time.monotonic() - start
    phases.memory[name] = {"start": before, "end": phases.sample()}


def memory_sample(market: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Process, DuckDB and Arrow memory in bytes; an unavailable source leaves its keys out.

    Arrow is read only when something already imported it.
    """
    sample = process_memory()
    try:
        row = market.execute(
            "SELECT coalesce(sum(memory_usage_bytes),0)::BIGINT, "
            "coalesce(sum(temporary_storage_bytes),0)::BIGINT FROM duckdb_memory()"
        ).fetchone()
    except duckdb.Error:
        row = None
    if row is not None:
        sample["duckdb_memory_bytes"], sample["duckdb_temporary_bytes"] = row
    arrow = sys.modules.get("pyarrow")
    if arrow is not None:
        pool = arrow.default_memory_pool()
        sample["arrow_allocated_bytes"] = pool.bytes_allocated()
        # None when the pool cannot tell its peak.
        if (peak := pool.max_memory()) is not None:
            sample["arrow_peak_bytes"] = peak
    return sample


def _kinds() -> tuple[tuple[str, ...], tuple[str, ...]]:
    """The operation kinds that evidence a generation, and every kind that only adds records."""
    from aegis_alpha.storage.promotion.engine import OPERATION_KIND  # noqa: PLC0415
    from aegis_alpha.storage.runs import RUN_OPERATION_KIND  # noqa: PLC0415
    from aegis_alpha.storage.strategy_registry import (  # noqa: PLC0415
        OPERATION_KIND as REGISTRY_KIND,
    )

    generations = (OPERATION_KIND, "market_publish")
    return generations, (
        *generations,
        "source_import",
        RUN_OPERATION_KIND,
        "strategy_import",
        REGISTRY_KIND,
    )


def _stream(cursor: object) -> Iterator[tuple[object, ...]]:
    """Rows of a SQLite or DuckDB result in bounded batches."""
    while batch := cast("list[tuple[object, ...]]", cast("Any", cursor).fetchmany(_BATCH)):
        yield from batch


def _marks(kinds: tuple[str, ...]) -> str:
    return ",".join("?" * len(kinds))


def _old_generations(kinds: tuple[str, ...]) -> str:
    """A CTE ``old(generation_id)``: the generations a completed operation evidenced.

    Materialized once, so each lookup is an index probe; ``storage_operations`` has no
    index on ``target_id`` and a correlated search would scan it for every generation.
    """
    return (
        "old(generation_id) AS MATERIALIZED (SELECT DISTINCT target_id FROM storage_operations "  # noqa: S608 -- code-owned SQL
        f"WHERE kind IN ({_marks(kinds)}) AND phase='COMPLETED' AND completed_at_us<=?)"
    )


def _source_old(workspace: Workspace, cursor: int, operation_id: object, source_id: object) -> bool:
    return (
        workspace.state.execute(
            "SELECT 1 FROM storage_operations WHERE operation_id=? AND kind='source_import' "
            "AND target_id=? AND phase='COMPLETED' AND completed_at_us<=?",
            (operation_id, source_id, cursor),
        ).fetchone()
        is not None
    )


def _snapshots(
    workspace: Workspace, cursor: int, keep: Callable[[set[str], object], None]
) -> tuple[int, set[str]]:
    """Old source files counted and the snapshots that are not old.

    A snapshot cited by an old generation and by no other committed one is old, and so
    is the ``sl:`` link of an old source marker.
    """
    kinds, _ = _kinds()
    stores = list(schema.connections(workspace).values()) if schema.ensure(workspace) else []

    def marked_old(source_id: str) -> bool:
        for store in stores:
            row = store.execute(
                "SELECT operation_id FROM source_library_commits WHERE source_id=?", [source_id]
            ).fetchone()
            if row is not None:
                return _source_old(workspace, cursor, row[0], source_id)
        return False

    files = 0
    new: set[str] = set()
    for snapshot_id, count, cited_old, cited_new in _stream(
        workspace.state.execute(
            f"WITH {_old_generations(kinds)}, cited(snapshot_id, old, new) AS MATERIALIZED ("  # noqa: S608 -- code-owned SQL
            "SELECT d.source_snapshot_id, "
            "sum(v.generation_id IN (SELECT generation_id FROM old)), "
            "sum(v.generation_id NOT IN (SELECT generation_id FROM old)) "
            "FROM dataset_sources d JOIN dataset_versions v "
            "ON v.dataset_id=d.dataset_id AND v.version=d.version "
            "WHERE v.status='committed' GROUP BY d.source_snapshot_id) "
            "SELECT s.snapshot_id, (SELECT count(*) FROM source_files f "
            "WHERE f.snapshot_id=s.snapshot_id), coalesce(c.old,0), coalesce(c.new,0) "
            "FROM source_snapshots s LEFT JOIN cited c ON c.snapshot_id=s.snapshot_id",
            (*kinds, cursor),
        )
    ):
        name = str(snapshot_id)
        if name.startswith(LINK_PREFIX):
            old = marked_old(name.removeprefix(LINK_PREFIX))
        else:
            old = bool(cited_old) and not cited_new
        if old:
            files += cast("int", count)
        else:
            keep(new, name)
    return files, new


def _classify(  # noqa: C901 -- one read transaction over every old-record count
    workspace: Workspace, cursor: int | None, allowance: int
) -> tuple[Coverage, Scope]:
    """Count the old records under ``cursor`` and collect the ones that are not.

    The cursor is read first when omitted. The state reads share one read transaction.
    The collected identifiers are charged as they are added, against an eighth of
    ``allowance`` like every other collection a verification keeps.
    """
    kinds, _ = _kinds()
    state = workspace.state
    held = 0

    def keep(into: set[str], identifier: object) -> None:
        nonlocal held
        held += _held(str(identifier))
        if held > allowance // 8:
            raise ComputeResourceError("verification scope exceeds materialization budget")
        into.add(str(identifier))

    owned = not state.in_transaction
    if owned:
        state.execute("BEGIN")
    try:
        if cursor is None:
            cursor = state.execute(
                "SELECT coalesce(max(completed_at_us),0) FROM storage_operations "
                "WHERE phase='COMPLETED'"
            ).fetchone()[0]
        operations = state.execute(
            "SELECT count(*) FROM storage_operations WHERE phase='COMPLETED' "
            "AND completed_at_us<=?",
            (cursor,),
        ).fetchone()[0]
        generations = 0
        new_generations: set[str] = set()
        for generation_id, old in _stream(
            state.execute(
                f"WITH {_old_generations(kinds)} SELECT v.generation_id, "  # noqa: S608 -- code-owned SQL
                "v.generation_id IN (SELECT generation_id FROM old) "
                "FROM dataset_versions v WHERE v.status='committed'",
                (*kinds, cursor),
            )
        ):
            if old:
                generations += 1
            else:
                keep(new_generations, generation_id)
        sources = 0
        new_sources: set[str] = set()
        stores = schema.connections(workspace).values() if schema.ensure(workspace) else ()
        for store in stores:
            for source_id, operation_id in _stream(
                store.execute("SELECT source_id,operation_id FROM source_library_commits")
            ):
                if _source_old(workspace, cursor, operation_id, source_id):
                    sources += 1
                else:
                    keep(new_sources, source_id)
        source_files, new_snapshots = _snapshots(workspace, cursor, keep)
    finally:
        if owned:
            state.rollback()
    coverage = Coverage(
        workspace.installation_id, cursor, operations, generations, sources, source_files
    )
    return coverage, Scope(
        frozenset(new_generations), frozenset(new_sources), frozenset(new_snapshots)
    )


def measure(workspace: Workspace, budget: ComputeBudget | None = None) -> Coverage:
    """What a verification that starts now covers, read before any check runs."""
    budget = budget or ComputeBudget(Fraction(1), 512 * 1024 * 1024)
    return _classify(workspace, None, budget.available_bytes)[0]


def _previous(workspace: Workspace, path: Path) -> Coverage | str:
    """The coverage a previous report claims, or the reason it cannot be used."""
    absolute = path.absolute()
    try:
        with DescriptorTree.open_path(absolute.parent) as tree:
            raw = tree.read_bytes(absolute.name, max_bytes=_MAX_REPORT_BYTES)
    except (OSError, DescriptorTreeError):
        return "no_previous_report"
    try:
        report = json.loads(raw)
    except ValueError:
        return "malformed_report"
    claimed = report.get("coverage") if isinstance(report, dict) else None
    if (
        not isinstance(claimed, dict)
        or report.get("verified") is not True
        or claimed.get("format") != COVERAGE_FORMAT
        or not isinstance(claimed.get("installation_id"), str)
        or any(
            isinstance(claimed.get(name), bool)
            or not isinstance(claimed.get(name), int)
            or not 0 <= claimed[name] <= _MAX_INTEGER
            for name in ("checked_through_us", *_COUNTS)
        )
    ):
        return "malformed_report"
    if claimed["installation_id"] != workspace.installation_id:
        return "foreign_installation"
    return Coverage(
        claimed["installation_id"],
        claimed["checked_through_us"],
        *(claimed[name] for name in _COUNTS),
    )


def resolve(
    workspace: Workspace, previous: Path, budget: ComputeBudget | None = None
) -> Scope | str:
    """The scope a verification since ``previous`` must check, or why it must be a full one."""
    budget = budget or ComputeBudget(Fraction(1), 512 * 1024 * 1024)
    claimed = _previous(workspace, previous)
    if isinstance(claimed, str):
        return claimed
    _, known = _kinds()
    if workspace.state.execute(
        "SELECT EXISTS (SELECT 1 FROM storage_operations WHERE phase='COMPLETED' "  # noqa: S608 -- code-owned SQL
        f"AND completed_at_us>? AND kind NOT IN ({_marks(known)}))",
        (claimed.checked_through_us, *known),
    ).fetchone()[0]:
        return "unknown_operation"
    recounted, scope = _classify(workspace, claimed.checked_through_us, budget.available_bytes)
    if recounted != claimed:
        return "coverage_changed"
    return scope


def verify_report(
    workspace: Workspace,
    *,
    budget: ComputeBudget | None = None,
    deep: bool = False,
    since: Path | None = None,
) -> dict[str, object]:
    """The logical verification report plus how it was scoped, what it covers and its phases.

    With ``since`` the verification is scoped when ``resolve`` finds the previous report
    usable; otherwise it is a full one and ``scope_fallback`` says why. The ``coverage``
    it carries is what a later ``--since`` run recounts. ``phase_memory`` holds a
    ``memory_sample`` at the start and the end of each phase ``phase_seconds`` times.
    """
    from aegis_alpha.storage.verification import verify_workspace  # noqa: PLC0415

    budget = budget or ComputeBudget(Fraction(1), 512 * 1024 * 1024)
    phases = Phases(lambda: memory_sample(workspace.market))
    scope: Scope | None = None
    fallback: str | None = None
    with phase(phases, "scope"):
        coverage = measure(workspace, budget)
        if since is not None:
            resolved = resolve(workspace, since, budget)
            if isinstance(resolved, str):
                fallback = resolved
            else:
                scope = resolved
    report = verify_workspace(workspace, budget=budget, deep=deep, scope=scope, phases=phases)
    report["scope"] = "full" if scope is None else "since"
    if fallback is not None:
        report["scope_fallback"] = fallback
    if scope is not None:
        report["scoped"] = {
            "generations": len(scope.generations),
            "sources": len(scope.sources),
            "source_files": sum(
                workspace.state.execute(
                    "SELECT count(*) FROM source_files WHERE snapshot_id=?", (snapshot,)
                ).fetchone()[0]
                for snapshot in scope.snapshots
            ),
        }
    report["coverage"] = coverage.as_json()
    report["phase_seconds"] = {name: round(value, 3) for name, value in phases.seconds.items()}
    report["phase_memory"] = phases.memory
    return report
