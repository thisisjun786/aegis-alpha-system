"""Workspace verification of a many-source installation under a small allocation."""

from __future__ import annotations

import hashlib
from fractions import Fraction
from typing import TYPE_CHECKING

import duckdb
import pyarrow as pa
import pytest

from aegis_alpha.compute_resources import ComputeBudget, ComputeResourceError
from aegis_alpha.storage import source_library
from aegis_alpha.storage.verification import verify_workspace
from aegis_alpha.storage.workspace import initialize, open_workspace

if TYPE_CHECKING:
    from pathlib import Path

_SOURCES = 3000
# 64 MiB outside DuckDB. Each marker with its intent is charged about 35 KiB, so
# the 3,000 together are charged about 100 MiB while any one of them fits easily.
_BUDGET = ComputeBudget(Fraction(1), 256 * 1024 * 1024)
_DAMAGED = "source-1500"


def _alter_manifest(home: Path, statement: str) -> None:
    with duckdb.connect(str(home / "market.duckdb")) as connection:
        connection.execute(statement, [_DAMAGED])


def test_many_sources_verify_within_a_budget_one_marker_fits(tmp_path: Path) -> None:
    """Markers are checked one at a time, so their number alone never refuses verification."""
    home = tmp_path / "aas"
    initialize(home)
    table = pa.table({"n": pa.array([1, 2], type=pa.int32())})
    with open_workspace(home, writable=True, strategy_write=True) as workspace:
        for index in range(_SOURCES):
            source_library.import_arrow(
                workspace,
                f"source-{index:04d}",
                hashlib.sha256(str(index).encode()).hexdigest(),
                "observations",
                pa.RecordBatchReader.from_batches(table.schema, table.to_batches()),
            )
    expected = {"sources": _SOURCES, "tables": _SOURCES, "rows": 2 * _SOURCES}
    with open_workspace(home) as workspace:
        assert verify_workspace(workspace, budget=_BUDGET)["source_library"] == expected
        assert verify_workspace(workspace, budget=_BUDGET, deep=True)["source_library"] == expected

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
