"""Workspace verification of a many-source installation under a small allocation."""

from __future__ import annotations

import hashlib
from fractions import Fraction
from typing import TYPE_CHECKING, Any

import duckdb
import pyarrow as pa
import pytest

from aegis_alpha.compute_resources import ComputeBudget, ComputeResourceError
from aegis_alpha.storage import source_library
from aegis_alpha.storage.verification import verify_workspace
from aegis_alpha.storage.workspace import Workspace, initialize, open_workspace

if TYPE_CHECKING:
    from pathlib import Path

_SOURCES = 3000
# 64 MiB outside DuckDB. Each marker with its intent is charged about 35 KiB, so
# the 3,000 together are charged about 100 MiB while any one of them fits easily.
_BUDGET = ComputeBudget(Fraction(1), 256 * 1024 * 1024)
_DAMAGED = "source-1500"
# Admission reads every store's markers twice (their charge and their rowids) before
# any marker is verified.
_ADMISSION_READS = 6


class _MarkerReads:
    """A connection that counts the statements reading the source commit markers."""

    def __init__(self, connection: Any) -> None:  # noqa: ANN401 -- either store's connection
        self._connection = connection
        self.reads = 0

    def execute(self, sql: str, *parameters: object) -> object:
        if "source_library_commits" in sql:
            self.reads += 1
        return self._connection.execute(sql, *parameters)

    def __getattr__(self, name: str) -> object:
        return getattr(self._connection, name)


def _marker_reads(
    workspace: Workspace, monkeypatch: pytest.MonkeyPatch, budget: ComputeBudget
) -> int:
    """How many statements one default source verification spends on markers."""
    counters = [_MarkerReads(getattr(workspace, name)) for name in ("state", "strategies")]
    counters.append(_MarkerReads(workspace.market))
    with monkeypatch.context() as patch:
        for name, counter in zip(("state", "strategies", "market"), counters, strict=True):
            patch.setattr(workspace, name, counter)
        source_library.verify_sources(workspace, budget=budget)
    return sum(counter.reads for counter in counters)


def _import(home: Path, count: int) -> None:
    initialize(home)
    table = pa.table({"n": pa.array([1, 2], type=pa.int32())})
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        for index in range(count):
            source_library.import_arrow(
                workspace,
                f"source-{index:04d}",
                hashlib.sha256(str(index).encode()).hexdigest(),
                "observations",
                pa.RecordBatchReader.from_batches(table.schema, table.to_batches()),
            )


def _alter_manifest(home: Path, statement: str, source_id: str = _DAMAGED) -> None:
    with duckdb.connect(str(home / "market.duckdb")) as connection:
        connection.execute(statement, [source_id])


def test_many_sources_verify_within_a_budget_one_marker_fits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Markers are read a run at a time, so their number alone never refuses verification."""
    home = tmp_path / "aas"
    _import(home, _SOURCES)
    expected = {"sources": _SOURCES, "tables": _SOURCES, "rows": 2 * _SOURCES}
    with open_workspace(home) as workspace:
        assert verify_workspace(workspace, budget=_BUDGET)["source_library"] == expected
        assert verify_workspace(workspace, budget=_BUDGET, deep=True)["source_library"] == expected
        # A statement per marker would read the markers at least 3,000 times.
        reads = _marker_reads(workspace, monkeypatch, _BUDGET)
        assert _ADMISSION_READS < reads < _ADMISSION_READS + _SOURCES // 20

    # The first and the last marker no longer match their intents.
    for source_id in ("source-0000", f"source-{_SOURCES - 1:04d}"):
        _alter_manifest(
            home,
            "UPDATE source_library_commits SET request_hash=reverse(request_hash) "
            "WHERE source_id=?",
            source_id,
        )
        with (
            open_workspace(home) as workspace,
            pytest.raises(ValueError, match="source marker/intent mismatch"),
        ):
            source_library.verify_sources(workspace, budget=_BUDGET)
        _alter_manifest(
            home,
            "UPDATE source_library_commits SET request_hash=reverse(request_hash) "
            "WHERE source_id=?",
            source_id,
        )

    # One record among the 3,000 no longer matches its stored table.
    _alter_manifest(
        home,
        "UPDATE source_library_commits SET manifest_json="
        """replace(manifest_json, '"rows":2', '"rows":3') WHERE source_id=?""",
    )
    with (
        open_workspace(home) as workspace,
        pytest.raises(ValueError, match="source library row count mismatch"),
    ):
        verify_workspace(workspace, budget=_BUDGET)

    # A single marker too large for the allocation is still refused before it is read.
    _alter_manifest(
        home,
        "UPDATE source_library_commits SET manifest_json="
        "repeat(' ', 4 * 1024 * 1024) || manifest_json WHERE source_id=?",
    )
    with open_workspace(home) as workspace, pytest.raises(ComputeResourceError):
        verify_workspace(workspace, budget=_BUDGET)


@pytest.mark.parametrize("damaged", range(5))
def test_every_marker_of_every_run_is_verified(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, damaged: int
) -> None:
    """Runs of two markers: damage on either side of a run boundary is still refused."""
    home = tmp_path / "aas"
    _import(home, 5)
    monkeypatch.setattr(source_library, "_CHUNK_ROWS", 2)
    with open_workspace(home) as workspace:
        # Three runs of at most two markers, after admission.
        assert _marker_reads(workspace, monkeypatch, _BUDGET) == _ADMISSION_READS + 3
    _alter_manifest(
        home,
        "UPDATE source_library_commits SET manifest_json="
        """replace(manifest_json, '"rows":2', '"rows":3') WHERE source_id=?""",
        f"source-{damaged:04d}",
    )
    with (
        open_workspace(home) as workspace,
        pytest.raises(ValueError, match="source library row count mismatch"),
    ):
        source_library.verify_sources(workspace, budget=_BUDGET)
